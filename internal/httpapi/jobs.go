package httpapi

import (
    "encoding/json"
    "errors"
    "net/http"

    "github.com/google/uuid"
    "github.com/jackc/pgx/v5"

    "github.com/altf4ples/jobplatform/internal/domain"
    "github.com/altf4ples/jobplatform/internal/storage"
)

type JobsHandler struct {
    jobs *storage.Jobs
}

func NewJobsHandler(jobs *storage.Jobs) *JobsHandler { return &JobsHandler{jobs: jobs} }

type createJobReq struct {
    Type    string          `json:"type"`
    Payload json.RawMessage `json:"payload"`
}

func (h *JobsHandler) Create(w http.ResponseWriter, r *http.Request) {
    var req createJobReq
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        writeErr(w, http.StatusBadRequest, "invalid json")
        return
    }
    if req.Type == "" {
        writeErr(w, http.StatusBadRequest, "type is required")
        return
    }
    if len(req.Payload) == 0 {
        req.Payload = json.RawMessage(`{}`)
    }

    job := domain.NewJob(req.Type, req.Payload, 3)
    if err := h.jobs.CreateWithOutbox(r.Context(), job); err != nil {
        writeErr(w, http.StatusInternalServerError, "db error")
        return
    }
    writeJSON(w, http.StatusAccepted, job)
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