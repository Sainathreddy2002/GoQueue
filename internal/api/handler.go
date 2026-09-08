package api

import (
	"encoding/json"
	"goqueue/internal/job"
	"goqueue/internal/queue"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"
)

type Handler struct {
	q *queue.PostgresQueue
}

func NewHandler(q *queue.PostgresQueue) *Handler {
	return &Handler{
		q: q,
	}
}

func (h *Handler) GetJob(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	j, err := h.q.Get(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]job.Job{"job": j})
}

func (h *Handler) AddJob(w http.ResponseWriter, r *http.Request) {
	var allowedNames = []string{"email", "default", "something"}
	var enqueueReq struct {
		Type         string          `json:"type"`
		Payload      json.RawMessage `json:"payload"`
		DelaySeconds int             `json:"delay_seconds"`
		Priority     int             `json:"priority"`
		QueueName    string          `json:"queue_name"`
	}
	id := uuid.New().String()
	if err := json.NewDecoder(r.Body).Decode(&enqueueReq); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	queueName := enqueueReq.QueueName
	if queueName == "" {
		queueName = "default"
	}
	if allowedQueueName := slices.Contains(allowedNames, queueName); !allowedQueueName {
		http.Error(w, "Invalid Queue Name", http.StatusBadRequest)
		return
	}

	_, _, err := h.q.Enqueue(job.Job{
		ID:          id,
		Payload:     enqueueReq.Payload,
		Type:        enqueueReq.Type,
		AvailableAt: time.Now().Add(time.Second * time.Duration(enqueueReq.DelaySeconds)),
		Priority:    enqueueReq.Priority,
		QueueName:   queueName,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"id": id, "status": string(job.StatusPending)})
}

func (h *Handler) ListFailed(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	failedJobs, err := h.q.ListFailed()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	json.NewEncoder(w).Encode(map[string][]job.Job{"jobs": failedJobs})
}

func (h *Handler) RetryFailed(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		http.Error(w, "invalid id", http.StatusBadRequest)
		return
	}
	msg, err := h.q.RetryFailedJob(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	json.NewEncoder(w).Encode(msg)
}
