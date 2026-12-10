package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
)

type Manager interface {
	Submit(context.Context, task.Submission) (task.Task, bool, error)
	Complete(context.Context, string) (task.Task, bool, error)
	Cancel(context.Context, string) (task.Task, bool, error)
	Overview(context.Context) (task.Overview, error)
	MaxGPU() int
}

type handler struct{ manager Manager }

func New(manager Manager) http.Handler {
	h := handler{manager: manager}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/tasks", h.submit)
	mux.HandleFunc("POST /api/tasks/{id}/complete", taskAction(manager.Complete))
	mux.HandleFunc("POST /api/tasks/{id}/cancel", taskAction(manager.Cancel))
	mux.HandleFunc("GET /api/overview", h.overview)
	return mux
}

type errorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

func (h handler) submit(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Name     string `json:"name"`
		GPUCount int    `json:"gpu_count"`
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 {
		writeError(w, http.StatusBadRequest, "INVALID_INPUT", "A single Idempotency-Key is required.", false)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || decoder.Decode(new(any)) != io.EOF {
		writeError(w, http.StatusBadRequest, "INVALID_INPUT", "Expected one JSON object with name and integer gpu_count.", false)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 9*time.Second)
	defer cancel()
	result, created, err := h.manager.Submit(ctx, task.Submission{Name: input.Name, GPUCount: input.GPUCount, Key: keys[0]})
	if err != nil {
		switch {
		case errors.Is(err, task.ErrInvalid):
			writeError(w, http.StatusBadRequest, "INVALID_INPUT", err.Error(), false)
		case errors.Is(err, task.ErrKeyConflict):
			writeError(w, http.StatusConflict, "IDEMPOTENCY_KEY_CONFLICT", err.Error(), false)
		case errors.Is(err, task.ErrClusterNotVerified):
			writeError(w, http.StatusServiceUnavailable, "CLUSTER_NOT_VERIFIED", err.Error(), true)
		case errors.Is(err, task.ErrClusterMismatch):
			writeError(w, http.StatusConflict, "CLUSTER_MISMATCH", err.Error(), false)
		default:
			slog.Warn("task acceptance could not be confirmed", "error", err)
			writeError(w, http.StatusServiceUnavailable, "ACCEPTANCE_UNKNOWN", "Task acceptance could not be confirmed. Retry with the same key and parameters.", true)
		}
		return
	}
	status := http.StatusOK
	if result.Phase == task.Submitting || result.Phase == task.Canceling {
		status = http.StatusAccepted
	} else if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, result)
}

func taskAction(action func(context.Context, string) (task.Task, bool, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 9*time.Second)
		defer cancel()
		id := r.PathValue("id")
		result, accepted, err := action(ctx, id)
		switch {
		case errors.Is(err, task.ErrTaskNotFound):
			writeError(w, http.StatusNotFound, "TASK_NOT_FOUND", task.ErrTaskNotFound.Error(), false)
		case errors.Is(err, task.ErrTaskStateConflict):
			writeError(w, http.StatusConflict, "TASK_STATE_CONFLICT", err.Error(), false)
		case errors.Is(err, task.ErrClusterMismatch):
			writeError(w, http.StatusConflict, "CLUSTER_MISMATCH", err.Error(), false)
		case err != nil:
			slog.Warn("task action could not be confirmed", "task_id", id, "path", r.URL.Path, "error", err)
			writeError(w, http.StatusServiceUnavailable, "ACTION_UNCONFIRMED", "The action could not be confirmed. Retry the same action.", true)
		case accepted:
			writeJSON(w, http.StatusAccepted, result)
		default:
			writeJSON(w, http.StatusOK, result)
		}
	}
}

func (h handler) overview(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	overview, err := h.manager.Overview(ctx)
	if err != nil {
		slog.Warn("overview unavailable", "error", err)
		writeError(w, http.StatusServiceUnavailable, "OVERVIEW_UNAVAILABLE", "The task database could not be read.", true)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		task.Overview
		MaxGPU int `json:"max_gpu_count"`
	}{Overview: overview, MaxGPU: h.manager.MaxGPU()})
}

func writeError(w http.ResponseWriter, status int, code, message string, retryable bool) {
	writeJSON(w, status, struct {
		Error errorBody `json:"error"`
	}{Error: errorBody{Code: code, Message: message, Retryable: retryable}})
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		slog.Debug("write response", "error", err)
	}
}
