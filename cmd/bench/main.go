package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"goqueue/internal/job"
	"goqueue/internal/queue"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const dsn = "postgres://sainath@localhost/goqueue?sslmode=disable"

func main() {
	mode := flag.String("mode", "", "enqueue | drain | retry")
	n := flag.Int("n", 10000, "number of jobs")
	workers := flag.Int("workers", 1, "worker count (drain/retry)")
	concurrency := flag.Int("c", 50, "enqueue concurrency")
	failRate := flag.Float64("fail-rate", 0, "random handler failure rate")
	sleep := flag.Duration("sleep", 10*time.Millisecond, "handler sleep")
	maxRetry := flag.Int("max-retry", 4, "max_retry stored on each job")
	flag.Parse()

	if *mode == "" {
		log.Fatal("usage: go run ./cmd/bench -mode enqueue|drain|retry")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(32)
	if err := db.Ping(); err != nil {
		log.Fatal(err)
	}
	q := queue.NewPostgresQueue(db)

	switch *mode {
	case "enqueue":
		reset(db)
		elapsed := enqueue(q, *n, *concurrency, *maxRetry)
		fmt.Printf("enqueue n=%d concurrency=%d elapsed=%s jobs_per_sec=%.1f\n",
			*n, *concurrency, elapsed.Round(time.Millisecond), float64(*n)/elapsed.Seconds())
	case "drain", "retry":
		rate := *failRate
		if *mode == "retry" && rate == 0 {
			rate = 0.30
		}
		reset(db)
		enqueueElapsed := enqueue(q, *n, *concurrency, *maxRetry)
		fmt.Printf("seeded %d jobs in %s (%.1f jobs/s)\n",
			*n, enqueueElapsed.Round(time.Millisecond), float64(*n)/enqueueElapsed.Seconds())

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		startWorkers(q, *workers, *sleep, rate, ctx)
		if rate > 0 {
			go func() {
				for {
					if ctx.Err() != nil {
						return
					}
					_ = q.RequeueFailed()
					time.Sleep(50 * time.Millisecond)
				}
			}()
		}

		drainElapsed, stats := waitUntilDone(db, *n, 15*time.Minute)
		cancel()
		uniques, dups := uniqueness(db)
		maxAttempts := maxRetryAttempts(db)
		completed, failed := statusCounts(db)

		fmt.Printf("mode=%s workers=%d sleep=%s fail_rate=%.2f n=%d\n", *mode, *workers, *sleep, rate, *n)
		fmt.Printf("drain_elapsed=%s jobs_per_sec=%.1f\n", drainElapsed.Round(time.Millisecond), float64(*n)/drainElapsed.Seconds())
		fmt.Printf("completed=%d failed=%d results_rows=%d duplicate_job_ids=%d max_retry_attempts=%d\n",
			completed, failed, uniques, dups, maxAttempts)
		fmt.Printf("final_status pending=%d processing=%d retrying=%d completed=%d failed=%d\n",
			stats.pending, stats.processing, stats.retrying, stats.completed, stats.failed)
		if completed != int64(*n) || dups != 0 || failed != 0 {
			os.Exit(1)
		}
	default:
		log.Fatalf("unknown mode %q", *mode)
	}
}

func reset(db *sql.DB) {
	if _, err := db.Exec(`TRUNCATE job_results, jobs`); err != nil {
		log.Fatal(err)
	}
}

func enqueue(q *queue.PostgresQueue, n, concurrency, maxRetry int) time.Duration {
	if concurrency < 1 {
		concurrency = 1
	}
	jobs := make(chan int, n)
	for i := 0; i < n; i++ {
		jobs <- i
	}
	close(jobs)

	var failed atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			for range jobs {
				_, _, err := q.Enqueue(job.Job{
					ID:          uuid.New().String(),
					Type:        "bench",
					Payload:     []byte(`{"source":"bench"}`),
					QueueName:   "default",
					AvailableAt: time.Now(),
					MaxRetry:    maxRetry,
				})
				if err != nil {
					failed.Add(1)
					log.Printf("enqueue error: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	if failed.Load() > 0 {
		log.Fatalf("enqueue failed for %d jobs", failed.Load())
	}
	return time.Since(start)
}

func startWorkers(q *queue.PostgresQueue, n int, sleep time.Duration, failRate float64, ctx context.Context) {
	for i := 0; i < n; i++ {
		go runWorker(q, sleep, failRate, ctx)
	}
}

func runWorker(q *queue.PostgresQueue, sleep time.Duration, failRate float64, ctx context.Context) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for {
		if ctx.Err() != nil {
			return
		}
		j, err := q.Claim("default")
		if err != nil {
			if errors.Is(err, queue.NoJobToClaimErr) {
				time.Sleep(2 * time.Millisecond)
				continue
			}
			log.Printf("claim error: %v", err)
			return
		}
		if sleep > 0 {
			time.Sleep(sleep)
		}
		if failRate > 0 && rng.Float64() < failRate {
			if err := q.FailJob(j.ID); err != nil {
				log.Printf("fail error: %v", err)
			}
			continue
		}
		if err := q.RecordResult(j.ID); err != nil {
			log.Printf("record error: %v", err)
		}
		if err := q.CompleteJob(j.ID); err != nil {
			log.Printf("complete error: %v", err)
		}
	}
}

type counts struct {
	pending, processing, retrying, completed, failed int64
}

func waitUntilDone(db *sql.DB, n int, timeout time.Duration) (time.Duration, counts) {
	deadline := time.Now().Add(timeout)
	start := time.Now()
	var last counts
	nextLog := time.Now()
	for {
		last = queryCounts(db)
		if last.completed == int64(n) && last.pending == 0 && last.processing == 0 && last.retrying == 0 {
			return time.Since(start), last
		}
		if last.failed > 0 && last.pending == 0 && last.processing == 0 && last.retrying == 0 {
			return time.Since(start), last
		}
		if time.Now().After(deadline) {
			log.Printf("timed out waiting for drain")
			return time.Since(start), last
		}
		if time.Now().After(nextLog) {
			fmt.Printf("  ... pending=%d processing=%d retrying=%d completed=%d failed=%d elapsed=%s\n",
				last.pending, last.processing, last.retrying, last.completed, last.failed, time.Since(start).Round(time.Second))
			nextLog = time.Now().Add(2 * time.Second)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func queryCounts(db *sql.DB) counts {
	var c counts
	rows, err := db.Query(`SELECT status, count(*) FROM jobs GROUP BY status`)
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var status string
		var n int64
		if err := rows.Scan(&status, &n); err != nil {
			log.Fatal(err)
		}
		switch job.Status(status) {
		case job.StatusPending:
			c.pending = n
		case job.StatusProcessing:
			c.processing = n
		case job.StatusRetrying:
			c.retrying = n
		case job.StatusCompleted:
			c.completed = n
		case job.StatusFailed:
			c.failed = n
		}
	}
	return c
}

func uniqueness(db *sql.DB) (rows int64, duplicateIDs int64) {
	if err := db.QueryRow(`SELECT count(*) FROM job_results`).Scan(&rows); err != nil {
		log.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM (SELECT job_id FROM job_results GROUP BY job_id HAVING count(*) > 1) d`).Scan(&duplicateIDs); err != nil {
		log.Fatal(err)
	}
	return rows, duplicateIDs
}

func maxRetryAttempts(db *sql.DB) int64 {
	var n sql.NullInt64
	if err := db.QueryRow(`SELECT max(retry_attempts) FROM jobs`).Scan(&n); err != nil {
		log.Fatal(err)
	}
	if n.Valid {
		return n.Int64
	}
	return 0
}

func statusCounts(db *sql.DB) (completed, failed int64) {
	c := queryCounts(db)
	return c.completed, c.failed
}
