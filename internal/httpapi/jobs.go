package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/altf4ples/jobplatform/internal/domain"
	"github.com/altf4ples/jobplatform/internal/observability"
	"github.com/altf4ples/jobplatform/internal/storage"
)

type JobsHandler struct {
	jobs    *storage.Jobs
	metrics *observability.Metrics
}

func NewJobsHandler(jobs *storage.Jobs, metrics ...*observability.Metrics) *JobsHandler {
	h := &JobsHandler{jobs: jobs}
	if len(metrics) > 0 {
		h.metrics = metrics[0]
	}
	return h
}

type createJobReq struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func (h *JobsHandler) Create(w http.ResponseWriter, r *http.Request) {
	req, err := decodeCreateJob(r.Body)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}

	job := domain.NewJob(req.Type, req.Payload, 3)
	if err := h.jobs.CreateWithOutbox(r.Context(), job); err != nil {
		writeErr(w, http.StatusInternalServerError, "db error")
		return
	}
	if h.metrics != nil {
		h.metrics.JobsCreated.Add(1)
	}
	writeJSON(w, http.StatusAccepted, job)
}

func decodeCreateJob(body io.Reader) (createJobReq, error) {
	var req createJobReq
	dec := json.NewDecoder(io.LimitReader(body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		return req, errors.New("invalid json")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return req, errors.New("request must contain a single JSON object")
	}
	req.Type = strings.TrimSpace(req.Type)
	if req.Type == "" {
		return req, errors.New("type is required")
	}
	if len(req.Payload) == 0 {
		req.Payload = json.RawMessage(`{}`)
	}
	if !json.Valid(req.Payload) {
		return req, errors.New("payload must be valid json")
	}
	return req, nil
}

func (h *JobsHandler) Get(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid id")
		return
	}
	job, err := h.jobs.GetByID(r.Context(), id)
	if errors.Is(err, pgx.ErrNoRows) {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "db error")
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
