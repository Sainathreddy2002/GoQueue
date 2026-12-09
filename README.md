# GoQueue

Postgres-backed job queue in Go: enqueue over HTTP, claim with `FOR UPDATE SKIP LOCKED`, retries with backoff, and a worker pool.

## Requirements

- Go 1.25+
- PostgreSQL 16+ (local is fine)

## Setup

```bash
createdb goqueue   # or use an existing DB

# Default DSN in cmd/server/main.go:
#   postgres://sainath@localhost/goqueue?sslmode=disable
# Change that string (or point psql at your DB) for your machine.

psql postgres://sainath@localhost/goqueue?sslmode=disable -f migrations/001_jobs.sql
psql postgres://sainath@localhost/goqueue?sslmode=disable -f migrations/002_jobs.sql
psql postgres://sainath@localhost/goqueue?sslmode=disable -f migrations/003_jobs.sql
psql postgres://sainath@localhost/goqueue?sslmode=disable -f migrations/004_jobs.sql
psql postgres://sainath@localhost/goqueue?sslmode=disable -f migrations/005_job_results.sql
```

## Run

```bash
go run ./cmd/server
# POST /addJob  GET /job  GET /stats  GET /failedJobs  POST /retryJob/{id}
```

`PORT` defaults to `8000`.

## Bench

Laptop numbers: [`BENCH_RESULTS.md`](BENCH_RESULTS.md).

```bash
go run ./cmd/bench -mode enqueue -n 10000 -c 50
go run ./cmd/bench -mode drain -n 10000 -workers 8 -sleep 10ms
go run ./cmd/bench -mode retry -n 10000 -workers 8 -sleep 10ms -fail-rate 0.3 -max-retry 12
```

Build with `go build -o bench ./cmd/bench` if you want a binary locally. **Do not commit `/bench`** — it is gitignored (a committed binary is a security red flag).
