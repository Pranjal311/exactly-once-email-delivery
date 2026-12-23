// Package api is the public HTTP interface.
package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"emailcamp/internal/campaign"
	"emailcamp/internal/webhook"
)

// Server wires handlers.
type Server struct {
	Campaigns *campaign.Service
	Webhooks  *webhook.Handler
	Log       *slog.Logger
}

// Routes returns the HTTP handler.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /campaigns", s.createCampaign)
	mux.HandleFunc("GET /campaigns/{id}", s.getCampaign)
	mux.HandleFunc("POST /campaigns/{id}/cancel", s.cancelCampaign)
	mux.HandleFunc("POST /contacts/{id}/unsubscribe", s.unsubscribe)
	mux.HandleFunc("POST /webhooks/provider", s.providerWebhook)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return s.logRequests(mux)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		lvl := slog.LevelDebug
		if rec.status >= 500 {
			lvl = slog.LevelError
		}
		s.Log.Log(r.Context(), lvl, "http request", "method", r.Method, "path", r.URL.Path,
			"status", rec.status, "duration_ms", time.Since(start).Milliseconds())
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// tenantFrom resolves the caller's tenant. It may come from the
// X-Tenant-ID header, the tenantId query parameter, or the body; if several
// are given they must agree. (Assumption: an upstream gateway authenticates
// the caller and sets X-Tenant-ID; see README.)
func tenantFrom(r *http.Request, bodyTenant string) (string, error) {
	var found string
	for _, v := range []string{r.Header.Get("X-Tenant-ID"), r.URL.Query().Get("tenantId"), bodyTenant} {
		if v == "" {
			continue
		}
		if found != "" && v != found {
			return "", errors.New("conflicting tenantId values in request")
		}
		found = v
	}
	if found == "" {
		return "", errors.New("tenantId is required (X-Tenant-ID header, tenantId query or body)")
	}
	return found, nil
}

// serviceError maps domain errors to HTTP responses; anything unexpected
// is a logged 500 (the client may retry: every endpoint is idempotent).
func (s *Server) serviceError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, campaign.ErrNotFound):
		writeErr(w, http.StatusNotFound, "not found")
	case errors.Is(err, campaign.ErrListNotFound):
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, campaign.ErrIdempotencyMismatch):
		writeErr(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, campaign.ErrInvalid):
		writeErr(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, campaign.ErrAlreadyCompleted):
		writeErr(w, http.StatusConflict, err.Error())
	case errors.Is(err, campaign.ErrCancelPending):
		w.Header().Set("Retry-After", "2")
		writeErr(w, http.StatusServiceUnavailable, err.Error())
	default:
		s.Log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeErr(w, http.StatusInternalServerError, "internal error")
	}
}

func (s *Server) createCampaign(w http.ResponseWriter, r *http.Request) {
	var req campaign.CreateRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	tenant, err := tenantFrom(r, req.TenantID)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	req.TenantID = tenant
	c, replay, err := s.Campaigns.Create(r.Context(), req, r.Header.Get("Idempotency-Key"))
	if err != nil {
		s.serviceError(w, r, err)
		return
	}
	status := http.StatusCreated
	if replay {
		status = http.StatusOK
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, status, c)
}

func (s *Server) getCampaign(w http.ResponseWriter, r *http.Request) {
	tenant, err := tenantFrom(r, "")
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	c, err := s.Campaigns.Get(r.Context(), tenant, r.PathValue("id"))
	if err != nil {
		s.serviceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, c)
}

// optionalBodyTenant reads {"tenantId": "..."} if a body is present.
func optionalBodyTenant(r *http.Request) (string, error) {
	b, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
	if err != nil || len(bytes.TrimSpace(b)) == 0 {
		return "", nil
	}
	var v struct {
		TenantID string `json:"tenantId"`
	}
	if err := json.Unmarshal(b, &v); err != nil {
		return "", errors.New("invalid JSON body")
	}
	return v.TenantID, nil
}

func (s *Server) cancelCampaign(w http.ResponseWriter, r *http.Request) {
	bt, err := optionalBodyTenant(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	tenant, err := tenantFrom(r, bt)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	c, err := s.Campaigns.Cancel(r.Context(), tenant, r.PathValue("id"))
	if err != nil {
		s.serviceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, c)
}

func (s *Server) unsubscribe(w http.ResponseWriter, r *http.Request) {
	bt, err := optionalBodyTenant(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	tenant, err := tenantFrom(r, bt)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	created, err := s.Campaigns.Unsubscribe(r.Context(), tenant, r.PathValue("id"))
	if err != nil {
		s.serviceError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"contactId": r.PathValue("id"), "suppressed": true, "alreadySuppressed": !created})
}

func (s *Server) providerWebhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "cannot read body")
		return
	}
	outcome, err := s.Webhooks.Handle(r.Context(), r.Header.Get("X-Provider-Timestamp"), r.Header.Get("X-Provider-Signature"), body)
	switch {
	case errors.Is(err, webhook.ErrBadSignature):
		s.Log.Warn("webhook rejected: bad signature", "remote", r.RemoteAddr)
		writeErr(w, http.StatusUnauthorized, err.Error())
	case errors.Is(err, webhook.ErrBadPayload):
		s.Log.Error("webhook rejected: bad payload", "err", err)
		writeErr(w, http.StatusBadRequest, err.Error())
	case err != nil:
		// Not persisted: non-2xx makes the provider retry.
		s.Log.Error("webhook processing failed", "err", err)
		writeErr(w, http.StatusInternalServerError, "internal error")
	default:
		writeJSON(w, http.StatusOK, map[string]string{"outcome": string(outcome)})
	}
}
