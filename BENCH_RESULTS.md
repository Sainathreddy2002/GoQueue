# GoQueue laptop numbers

Measured 2026-12-09 on local Postgres. 10,000 jobs per run.

## Machine

- MacBook Air (Mac14,2)
- Apple M2, 8 cores (4 performance + 4 efficiency)
- 8 GB RAM
- macOS 27.2 (Build 26B123), arm64
- Go 1.27.1 darwin/arm64
- PostgreSQL 16.15 (Homebrew)

## Enqueue

`go run ./cmd/bench -mode enqueue -n 10000 -c 50`

- 10,000 inserts, 50 concurrent goroutines
- 313 ms
- **31,929 jobs/s**

(No HTTP load tool: the API is net/http, not Gin.)

## Processing (handler sleeps 10 ms)

`go run ./cmd/bench -mode drain -n 10000 -workers N -sleep 10ms`

| Workers | Elapsed | Jobs/s |
|--------:|--------:|-------:|
| 1 | 4m 7s | **40.4** |
| 4 | 53.1 s | **188.2** |
| 8 | 27.3 s | **366.5** |

Sleep floor is 100 jobs/s per worker. Claim is a sequential scan + sort (`FOR UPDATE SKIP LOCKED`), so 1 worker sits below that floor.

## No duplicate claims across concurrent workers

After each drain, every successful job wrote its ID to `job_results`. This checks that `FOR UPDATE SKIP LOCKED` did not hand the same pending job to two workers in the same run. Stuck-job requeue can still let a job run twice in rare cases (worker dies after side effects, before complete).

```sql
SELECT count(*) FROM job_results;                          -- 10000
SELECT job_id FROM job_results GROUP BY job_id HAVING count(*) > 1;
-- 0 rows
```

Same result on the 1, 4, and 8 worker runs: 10,000 rows, zero duplicates.

## Retries

Handler failed 30% of the time at random. `max_retry=12`. 8 workers.

`go run ./cmd/bench -mode retry -n 10000 -workers 8 -sleep 10ms -fail-rate 0.3 -max-retry 12`

- Every job completed: 10,000 completed, 0 failed
- Results table still 10,000 rows / 0 duplicate IDs
- Highest `retry_attempts`: **9** (succeeded on the 10th try)
- Wall time 8m 47s, dominated by exponential backoff on one unlucky job (2^(9-1) = 256s)

Retry-attempt histogram:

| retry_attempts | jobs |
|---------------:|-----:|
| 0 | 6975 |
| 1 | 2105 |
| 2 | 641 |
| 3 | 199 |
| 4 | 53 |
| 5 | 18 |
| 6 | 6 |
| 7 | 2 |
| 9 | 1 |
