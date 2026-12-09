package queue

import (
	"database/sql"
	"errors"
	"goqueue/internal/job"
	"math"
	"time"
)

type PostgresQueue struct {
	db *sql.DB
}

type SatusStat struct {
	pending    int
	processing int
	retrying   int
	completed  int
	failed     int
}

func NewPostgresQueue(db *sql.DB) *PostgresQueue {
	return &PostgresQueue{
		db: db,
	}
}

func (q *PostgresQueue) Enqueue(j job.Job) (string, job.Status, error) {
	payloadDb := j.Payload
	if payloadDb == nil {
		payloadDb = []byte("{}")
	}
	var idempotencyKey any
	idempotencyKey = j.IdempotencyKey
	if idempotencyKey == "" {
		idempotencyKey = nil
	}
	priority := j.Priority
	if priority == 0 {
		priority = 2
	}
	maxRetry := j.MaxRetry
	if maxRetry == 0 {
		maxRetry = 4
	}
	_, err := q.db.Exec(`insert into jobs (id,type,payload,status,created_at,updated_at,error,max_retry,retry_attempts,available_at,priority,queue_name,idempotency_key) values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, j.ID, j.Type, payloadDb, job.StatusPending, time.Now(), time.Now(), j.Error, maxRetry, 0, j.AvailableAt, priority, j.QueueName, idempotencyKey)
	if err != nil {
		return "", "", err
	}
	return j.ID, job.StatusPending, nil
}

func (q *PostgresQueue) CheckIfIdempotencyKeyExists(idempotency_key string) (string, bool, error) {
	if idempotency_key == "" {
		return "", false, nil
	}
	var key string
	var id string
	err := q.db.QueryRow(`select id,idempotency_key from jobs where idempotency_key=$1`, idempotency_key).Scan(&id, &key)
	if err != nil {
		if err == sql.ErrNoRows {
			return "", false, nil
		}
		return "", false, err
	}
	if key != idempotency_key {
		return "", false, errors.New("No match found")
	} else {
		return id, true, nil
	}

}

func (q *PostgresQueue) Get(id string) (job.Job, error) {
	var j job.Job
	var started_at sql.NullTime
	err := q.db.QueryRow(`Select id,payload,type,status,created_at,updated_at,error,max_retry,retry_attempts,started_at,priority from jobs where id=$1`, id).Scan(&j.ID, &j.Payload, &j.Type, &j.Status, &j.CreatedAt, &j.UpdatedAt, &j.Error, &j.MaxRetry, &j.RetryAttempts, &started_at, &j.Priority)
	if err != nil {
		return job.Job{}, err
	}
	if started_at.Valid {
		j.StartedAt = started_at.Time
	} else {
		j.StartedAt = time.Time{}
	}
	return j, nil
}

func (q *PostgresQueue) Claim(queueName string) (job.Job, error) {
	if queueName == "" {
		queueName = "default"
	}
	tx, txErr := q.db.Begin()
	if txErr != nil {
		return job.Job{}, txErr
	}
	var id string
	err := tx.QueryRow(`select id from jobs where status='pending' and (available_at IS NULL or available_at<=NOW()) and queue_name=$1 order by GREATEST(1,priority-FLOOR(EXTRACT(EPOCH FROM(NOW()-created_at))/30)) ASC, created_at ASC for update skip locked limit 1`, queueName).Scan(&id)
	if err != nil {
		tx.Rollback()
		if err == sql.ErrNoRows {
			return job.Job{}, NoJobToClaimErr
		}
		return job.Job{}, err
	}
	_, updateErr := tx.Exec(`update jobs  set updated_at=$1,status=$2,started_at=$3 where id=$4`, time.Now(), job.StatusProcessing, time.Now(), id)
	if updateErr != nil {
		tx.Rollback()
		return job.Job{}, updateErr
	}
	tx.Commit()
	j, err := q.Get(id)
	if err != nil {
		return job.Job{}, err
	}
	return j, nil
}

func (q *PostgresQueue) RecordResult(jobID string) error {
	_, err := q.db.Exec(`INSERT INTO job_results (job_id) VALUES ($1)`, jobID)
	return err
}

func (q *PostgresQueue) CompleteJob(id string) error {
	_, err := q.db.Exec(`Update jobs set status=$1,updated_at=$2 where id=$3 and status=$4`, job.StatusCompleted, time.Now(), id, job.StatusProcessing)
	if err != nil {
		return err
	}
	return nil
}

func (q *PostgresQueue) FailJob(id string) error {
	j, getErr := q.Get(id)
	if getErr != nil {
		return getErr
	}
	if j.MaxRetry > j.RetryAttempts {
		j.RetryAttempts = j.RetryAttempts + 1
		j.Status = job.StatusRetrying
		delay := math.Pow(2, float64(j.RetryAttempts-1))
		j.AvailableAt = time.Now().Add(time.Second * time.Duration(delay))
	} else {
		j.Status = job.StatusFailed
	}
	j.UpdatedAt = time.Now()
	_, err := q.db.Exec(`update jobs set status=$1,retry_attempts=$2,available_at=$3,updated_at=$4 where id=$5`, j.Status, j.RetryAttempts, j.AvailableAt, j.UpdatedAt, j.ID)
	if err != nil {
		return err
	}
	return nil
}

func (q *PostgresQueue) Requeue(timeout time.Duration) error {
	_, err := q.db.Exec(`update jobs set started_at=NULL, updated_at=NOW(),status='pending' where status='processing' and started_at<NOW()-($1* INTERVAL '1 second')`, timeout.Seconds())
	return err
}

func (q *PostgresQueue) RequeueFailed() error {
	_, err := q.db.Exec(`update jobs set status='pending',available_at=NULL,updated_at=NOW() where status='retrying' and max_retry> retry_attempts and available_at<=NOW()`)
	if err != nil {
		return err
	}
	_, err1 := q.db.Exec(`update jobs set status='failed',updated_at=NOW(),available_at=NULL where status='retrying' and max_retry=retry_attempts`)
	return err1
}

func (q *PostgresQueue) ListFailed() ([]job.Job, error) {
	rows, err := q.db.Query(`select id,type,payload,error from jobs where status=$1 and max_retry=retry_attempts`, job.StatusFailed)
	if err != nil {
		return []job.Job{}, err
	}
	var jobList []job.Job
	defer rows.Close()
	for rows.Next() {
		var j job.Job
		scanErr := rows.Scan(&j.ID, &j.Type, &j.Payload, &j.Error)
		if scanErr != nil {
			return []job.Job{}, scanErr
		}
		jobList = append(jobList, j)
	}
	return jobList, nil
}

func (q *PostgresQueue) RetryFailedJob(id string) (string, error) {
	result, err := q.db.Exec(`update jobs set status=$1,retry_attempts=0 where id=$2 and status='failed' and max_retry=retry_attempts`, job.StatusPending, id)
	if err != nil {
		return "", err
	}
	rows, rowErr := result.RowsAffected()
	if rowErr != nil {
		return "", rowErr
	}
	if rows == 0 {
		return "", errors.New("Max retries not reached yet")
	}
	return "success", nil
}

type QueueStatusCounts struct {
	QueueName  string `json:"queue_name"`
	Pending    int64  `json:"pending"`
	Processing int64  `json:"processing"`
	Retrying   int64  `json:"retrying"`
	Completed  int64  `json:"completed"`
	Failed     int64  `json:"failed"`
}

type Stats struct {
	ByStatus map[string]int64    `json:"by_status"`
	ByQueue  []QueueStatusCounts `json:"by_queue"`
}

func (q *PostgresQueue) GetStats() (Stats, error) {
	stats := Stats{
		ByStatus: map[string]int64{
			string(job.StatusPending):    0,
			string(job.StatusProcessing): 0,
			string(job.StatusRetrying):   0,
			string(job.StatusCompleted):  0,
			string(job.StatusFailed):     0,
		},
		ByQueue: []QueueStatusCounts{},
	}

	// rows like: pending|12, completed|100
	statusRows, err := q.db.Query(`SELECT status, count(*) FROM jobs GROUP BY status`)
	if err != nil {
		return Stats{}, err
	}
	defer statusRows.Close()
	for statusRows.Next() {
		var status string
		var count int64
		if scanErr := statusRows.Scan(&status, &count); scanErr != nil {
			return Stats{}, scanErr
		}
		stats.ByStatus[status] = count
	}
	if err := statusRows.Err(); err != nil {
		return Stats{}, err
	}

	// rows like: default|pending|10, email|completed|5
	// fold into one object per queue_name
	queueRows, err := q.db.Query(`SELECT queue_name, status, count(*) FROM jobs GROUP BY queue_name, status ORDER BY queue_name`)
	if err != nil {
		return Stats{}, err
	}
	defer queueRows.Close()

	byName := map[string]*QueueStatusCounts{}
	order := []string{}
	for queueRows.Next() {
		var queueName, status string
		var count int64
		if scanErr := queueRows.Scan(&queueName, &status, &count); scanErr != nil {
			return Stats{}, scanErr
		}
		qc, ok := byName[queueName]
		if !ok {
			qc = &QueueStatusCounts{QueueName: queueName}
			byName[queueName] = qc
			order = append(order, queueName)
		}
		switch job.Status(status) {
		case job.StatusPending:
			qc.Pending = count
		case job.StatusProcessing:
			qc.Processing = count
		case job.StatusRetrying:
			qc.Retrying = count
		case job.StatusCompleted:
			qc.Completed = count
		case job.StatusFailed:
			qc.Failed = count
		}
	}
	if err := queueRows.Err(); err != nil {
		return Stats{}, err
	}
	for _, name := range order {
		stats.ByQueue = append(stats.ByQueue, *byName[name])
	}
	return stats, nil
}
