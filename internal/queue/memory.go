package queue

import (
	"errors"
	"goqueue/internal/job"
	"math"
	"sync"
	"time"
)

var JobDoesntExistErr = errors.New("Job doesn't exist")
var StatusMismatchErr = errors.New("Status mismatched")
var NoJobToClaimErr = errors.New("No pending job to claim")

type MemoryQueue struct {
	mu   sync.Mutex
	jobs map[string]*job.Job
}

func NewMemoryQueue() *MemoryQueue {
	return &MemoryQueue{
		jobs: make(map[string]*job.Job),
	}
}

func (m *MemoryQueue) Enqueue(j job.Job) (string, job.Status) {
	m.mu.Lock()
	defer m.mu.Unlock()
	val, ok := m.jobs[j.ID]
	if !ok {
		m.jobs[j.ID] = &job.Job{
			ID:            j.ID,
			Status:        job.StatusPending,
			Type:          j.Type,
			Payload:       j.Payload,
			CreatedAt:     time.Now(),
			UpdatedAt:     time.Now(),
			Error:         j.Error,
			MaxRetry:      4,
			RetryAttempts: 0,
		}
		return j.ID, job.StatusPending
	}
	val.Status = job.StatusPending
	m.jobs[j.ID] = val
	return j.ID, job.StatusPending
}

func (m *MemoryQueue) Get(id string) (job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	val, ok := m.jobs[id]
	if !ok {
		return job.Job{}, JobDoesntExistErr
	}
	return *val, nil
}

func (m *MemoryQueue) Claim() (job.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, val := range m.jobs {
		if val.Status == job.StatusPending {
			val.Status = job.StatusProcessing
			val.UpdatedAt = time.Now()
			val.StartedAt = time.Now()
			return *val, nil
		}
	}
	return job.Job{}, NoJobToClaimErr
}

func (m *MemoryQueue) Complete(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	val, ok := m.jobs[id]
	if !ok {
		return JobDoesntExistErr
	}
	if val.Status != job.StatusProcessing {
		return StatusMismatchErr
	}
	val.Status = job.StatusCompleted
	val.UpdatedAt = time.Now()
	return nil
}

func (m *MemoryQueue) Fail(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	val, ok := m.jobs[id]
	if !ok {
		return JobDoesntExistErr
	}
	if val.MaxRetry > val.RetryAttempts {
		val.Status = job.StatusRetrying
		val.UpdatedAt = time.Now()
		val.RetryAttempts = val.RetryAttempts + 1
		delay := math.Pow(2, float64(val.RetryAttempts-1))
		val.AvailableAt = time.Now().Add(time.Second * time.Duration(delay))
	} else {
		val.Status = job.StatusFailed
	}
	return nil
}

func (m *MemoryQueue) RequeueStuck(timeout time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, val := range m.jobs {
		if val.Status == job.StatusProcessing && time.Since(val.StartedAt) > timeout {
			val.StartedAt = time.Time{}
			val.UpdatedAt = time.Now()
			val.Status = job.StatusPending
		}
	}
}

func (m *MemoryQueue) RequeueFailed() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, val := range m.jobs {
		if val.Status == job.StatusRetrying {
			if val.MaxRetry == val.RetryAttempts {
				val.Status = job.StatusFailed
			} else if val.MaxRetry > val.RetryAttempts {
				if time.Now().After(val.AvailableAt) {
					val.Status = job.StatusPending
					val.AvailableAt = time.Time{}
				} else {
					val.Status = job.StatusRetrying
				}
			}
		}
	}
}

func (m *MemoryQueue) ListFailed() []*job.Job {
	m.mu.Lock()
	defer m.mu.Unlock()
	var failedJobs []*job.Job
	for _, val := range m.jobs {
		if val.Status == job.StatusFailed && val.MaxRetry == val.RetryAttempts {
			failedJobs = append(failedJobs, val)
		}
	}
	return failedJobs
}

func (m *MemoryQueue) RetryFailedJob(id string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	val, ok := m.jobs[id]
	if !ok {
		return "", JobDoesntExistErr
	}
	if val.Status == job.StatusFailed && val.MaxRetry == val.RetryAttempts {
		val.RetryAttempts = 0
		val.Status = job.StatusPending
		m.jobs[id] = val
		return "Success", nil
	}
	if val.Status != job.StatusFailed {
		return "", errors.New("Invalid job status")
	}
	return "", errors.New("Max retries not reached yet")
}
