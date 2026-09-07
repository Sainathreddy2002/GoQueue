package api

import (
	"encoding/json"
	"goqueue/internal/job"
	"goqueue/internal/queue"
	"net/http"

	"github.com/google/uuid"
)

type Handler struct {
	q *queue.MemoryQueue
}

func NewHandler(q *queue.MemoryQueue) *Handler {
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
	var enqueueReq struct {
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}
	id := uuid.New().String()
	if err := json.NewDecoder(r.Body).Decode(&enqueueReq); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	h.q.Enqueue(job.Job{
		ID:      id,
		Payload: enqueueReq.Payload,
		Type:    enqueueReq.Type,
	})
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"id": id, "status": string(job.StatusPending)})
}
