CREATE TABLE IF NOT EXISTS job_results (
  id BIGSERIAL PRIMARY KEY,
  job_id TEXT NOT NULL,
  completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS job_results_job_id_idx ON job_results (job_id);
