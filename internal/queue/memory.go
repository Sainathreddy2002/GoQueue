package queue

import (
	"errors"
	"goqueue/internal/job"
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
			ID:        j.ID,
			Status:    job.StatusPending,
			Type:      j.Type,
			Payload:   j.Payload,
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
			Error:     j.Error,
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
	val.Status = job.StatusFailed
	val.UpdatedAt = time.Now()
	return nil
}
