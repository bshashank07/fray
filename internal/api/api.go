// Package api implements Fray's HTTP API.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode"

	"fray/internal/store"
)

const (
	maxBodyBytes         = 1 << 20 // 1 MiB
	maxIdempotencyKeyLen = 255
	defaultPayload       = `{}`
)

// Limits bounds how long a client may hold a connection.
type Limits struct {
	ReadHeaderTimeout time.Duration // time to send the request headers
	ReadTimeout       time.Duration // time to send the whole request, including the body
	WriteTimeout      time.Duration // time from end of headers until the response is written
	IdleTimeout       time.Duration // keep-alive time between requests
}

// DefaultLimits are the limits used by cmd/api.
var DefaultLimits = Limits{
	ReadHeaderTimeout: 5 * time.Second,
	ReadTimeout:       10 * time.Second,
	WriteTimeout:      15 * time.Second,
	IdleTimeout:       60 * time.Second,
}

const maxHeaderBytes = 64 << 10 // 64 KiB

// NewServer returns an HTTP server for h with the given limits. A client that
// stalls while sending its body gets 408 once ReadTimeout passes.
func NewServer(addr string, h http.Handler, l Limits) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: l.ReadHeaderTimeout,
		ReadTimeout:       l.ReadTimeout,
		WriteTimeout:      l.WriteTimeout,
		IdleTimeout:       l.IdleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}
}

// Handler serves the Fray HTTP API.
type Handler struct {
	store *store.Store
	log   *slog.Logger
	mux   *http.ServeMux
}

// New returns a Handler with all routes registered.
func New(s *store.Store, log *slog.Logger) *Handler {
	h := &Handler{store: s, log: log, mux: http.NewServeMux()}
	h.mux.HandleFunc("GET /health", h.health)
	h.mux.HandleFunc("POST /jobs", h.createJob)
	h.mux.HandleFunc("GET /jobs/{id}", h.getJob)
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

// health reports that the process is up. It does not check the database.
func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

type createJobRequest struct {
	IdempotencyKey string          `json:"idempotency_key"`
	Payload        json.RawMessage `json:"payload"`
}

// createJob handles POST /jobs. It responds only after the job is committed:
//
//	201 Created   new job
//	200 OK        same idempotency key and equivalent payload: existing job
//	409 Conflict  same idempotency key, different payload
//	400           invalid request, including values PostgreSQL cannot store
//	408           body not fully received within the server's ReadTimeout
//	413           body larger than maxBodyBytes
//	500           unexpected failure (details are logged, not returned)
func (h *Handler) createJob(w http.ResponseWriter, r *http.Request) {
	var req createJobRequest
	if status, msg := decodeBody(w, r, &req); status != 0 {
		writeError(w, status, msg)
		return
	}
	req.IdempotencyKey = strings.TrimSpace(req.IdempotencyKey)
	if req.IdempotencyKey == "" {
		writeError(w, http.StatusBadRequest, "idempotency_key is required")
		return
	}
	if len(req.IdempotencyKey) > maxIdempotencyKeyLen {
		writeError(w, http.StatusBadRequest,
			fmt.Sprintf("idempotency_key must be at most %d bytes", maxIdempotencyKeyLen))
		return
	}
	if strings.IndexFunc(req.IdempotencyKey, unicode.IsControl) >= 0 {
		writeError(w, http.StatusBadRequest, "idempotency_key must not contain control characters")
		return
	}
	if len(req.Payload) == 0 {
		req.Payload = json.RawMessage(defaultPayload)
	}

	job, created, err := h.store.CreateJob(r.Context(), req.IdempotencyKey, req.Payload)
	switch {
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, store.ErrInvalidInput):
		// A fixed message: the underlying database error is not exposed.
		writeError(w, http.StatusBadRequest, "payload contains a value that cannot be stored "+
			`(for example "\u0000" in a string, an unpaired UTF-16 surrogate, `+
			"an out-of-range number, or excessive nesting)")
	case err != nil:
		h.internalError(w, "create job", err)
	case created:
		w.Header().Set("Location", fmt.Sprintf("/jobs/%d", job.ID))
		writeJSON(w, http.StatusCreated, job)
	default:
		writeJSON(w, http.StatusOK, job)
	}
}

// getJob handles GET /jobs/{id}.
func (h *Handler) getJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "job id must be a positive integer")
		return
	}

	job, err := h.store.GetJob(r.Context(), id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case err != nil:
		h.internalError(w, "get job", err)
	default:
		writeJSON(w, http.StatusOK, job)
	}
}

// decodeBody decodes exactly one JSON object from the request body into v.
// The body is limited to maxBodyBytes, unknown fields are rejected, and
// nothing but whitespace may follow the object. On failure it returns an
// HTTP status and a client-safe message; on success it returns 0, "".
func decodeBody(w http.ResponseWriter, r *http.Request, v any) (int, string) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(v); err != nil {
		return bodyError(err)
	}
	// A second decode must hit end of input. (dec.More is not enough: it
	// reports false for a trailing "]" or "}".)
	if err := dec.Decode(&json.RawMessage{}); !errors.Is(err, io.EOF) {
		if err != nil {
			if status, msg := bodyError(err); status != http.StatusBadRequest {
				return status, msg
			}
		}
		return http.StatusBadRequest, "invalid JSON body: unexpected data after the JSON object"
	}
	return 0, ""
}

// bodyError maps a body read or decode error to a status and a message that
// does not reveal internal details.
func bodyError(err error) (int, string) {
	var (
		tooLarge  *http.MaxBytesError
		syntaxErr *json.SyntaxError
		typeErr   *json.UnmarshalTypeError
	)
	switch {
	case errors.Is(err, os.ErrDeadlineExceeded):
		return http.StatusRequestTimeout, "request body was not received in time"
	case errors.As(err, &tooLarge):
		return http.StatusRequestEntityTooLarge,
			fmt.Sprintf("request body must be at most %d bytes", maxBodyBytes)
	case errors.As(err, &syntaxErr):
		return http.StatusBadRequest, "invalid JSON body: " + syntaxErr.Error()
	case errors.As(err, &typeErr):
		return http.StatusBadRequest, fmt.Sprintf("invalid JSON body: field %q has the wrong type", typeErr.Field)
	case errors.Is(err, io.EOF):
		return http.StatusBadRequest, "request body is empty"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return http.StatusBadRequest, "invalid JSON body: unexpected end of input"
	case strings.HasPrefix(err.Error(), "json: unknown field "):
		// encoding/json has no exported type for this error.
		return http.StatusBadRequest, "invalid JSON body: " + strings.TrimPrefix(err.Error(), "json: ")
	default:
		return http.StatusBadRequest, "invalid JSON body"
	}
}

// internalError logs the real error and returns a generic message, so that
// database details are not exposed to clients.
func (h *Handler) internalError(w http.ResponseWriter, op string, err error) {
	h.log.Error(op, "err", err)
	writeError(w, http.StatusInternalServerError, "internal server error")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
