package job

import (
	"encoding/json"
	"time"
)

type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
	StatusRetrying   Status = "retrying"
)

type Job struct {
	ID             string
	Type           string
	Payload        json.RawMessage
	Status         Status
	Error          string
	CreatedAt      time.Time
	UpdatedAt      time.Time
	StartedAt      time.Time
	MaxRetry       int
	RetryAttempts  int
	AvailableAt    time.Time
	Priority       int
	QueueName      string
	IdempotencyKey string
}
