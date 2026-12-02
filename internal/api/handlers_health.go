package api

import (
	"context"
	"encoding/json"
	"net/http"
)

// HealthResponse represents the payload returned by the GET /healthz probe.
type HealthResponse struct {
	Status string `json:"status"`
}

// ReadyResponse represents the payload returned by the GET /readyz probe.
type ReadyResponse struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// ReadyChecker defines an interface for probing dependency readiness.
type ReadyChecker interface {
	Ping(ctx context.Context) error
}

// ErrorResponse represents standard JSON error payloads across the API.
type ErrorResponse struct {
	Error string `json:"error"`
}

// writeJSON writes a JSON response with the given status code and application/json Content-Type header.
func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// writeError writes a standard JSON error response with the given status code.
func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, ErrorResponse{Error: message})
}

func allowProbeMethod(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return false
	}
	return true
}

func writeProbeResponse(w http.ResponseWriter, r *http.Request, status int, data any) {
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		return
	}
	writeJSON(w, status, data)
}

// HealthzHandler returns an http.HandlerFunc that responds to process liveness checks.
// GET requests return HTTP 200 with the JSON liveness response.
// HEAD requests return HTTP 200 with identical headers and an empty response body.
// Other unsupported methods return HTTP 405 Method Not Allowed with Allow: GET, HEAD.
func HealthzHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowProbeMethod(w, r) {
			return
		}
		writeProbeResponse(w, r, http.StatusOK, HealthResponse{Status: "ok"})
	}
}

// ReadyzHandler returns an http.HandlerFunc that verifies database connectivity via a ping check.
// GET requests return HTTP 200 only when PostgreSQL can be reached and HTTP 503 otherwise.
// HEAD requests return the corresponding status code with headers and an empty body.
// Other unsupported methods return HTTP 405 Method Not Allowed with Allow: GET, HEAD.
func ReadyzHandler(checker ReadyChecker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowProbeMethod(w, r) {
			return
		}

		if checker == nil || checker.Ping(r.Context()) != nil {
			writeProbeResponse(w, r, http.StatusServiceUnavailable, ReadyResponse{
				Status: "unavailable",
				Error:  "database unavailable",
			})
			return
		}

		writeProbeResponse(w, r, http.StatusOK, ReadyResponse{Status: "ready"})
	}
}
