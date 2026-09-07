package queue

import (
	"database/sql"
	"goqueue/internal/job"
)

type PostgresQueue struct {
	db *sql.DB
}

func NewPostgresQueue(db *sql.DB) *PostgresQueue {
	return &PostgresQueue{
		db: db,
	}
}

func (db *PostgresQueue) Enqueue(j job.Job) (string, job.Status, error) {
	_, err := db.db.Exec(`insert into jobs (id,type,payload,status,created_at,updated_at,error,max_retry,retry_attempts) values ($1,$2,$3,$4,$5,$6,$7,$8,$9)`, j.ID, j.Type, j.Payload, j.Status, j.CreatedAt, j.UpdatedAt, j.Error, j.MaxRetry, j.RetryAttempts)
	if err != nil {
		return "", "", err
	}
	return j.ID, j.Status, nil
}
