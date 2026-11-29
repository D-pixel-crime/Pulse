package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"pulse/internal/model"
	"pulse/internal/store"
)

// AdminRepository defines the persistence contract for administrator client and API-key provisioning.
type AdminRepository interface {
	CreateClientWithKey(ctx context.Context, clientName string, keyID uuid.UUID, keyName string, keyHash []byte) (*model.Client, *model.APIKey, error)
	CreateAPIKey(ctx context.Context, clientID, keyID uuid.UUID, keyName string, keyHash []byte) (*model.APIKey, error)
	RevokeAPIKey(ctx context.Context, keyID uuid.UUID) error
}

// CreateClientRequest represents the incoming JSON payload for provisioning a new client.
type CreateClientRequest struct {
	Name string `json:"name"`
}

// CreateAPIKeyRequest represents the incoming JSON payload for issuing an additional API key.
type CreateAPIKeyRequest struct {
	Name string `json:"name"`
}

// IssuedClientKeySummary represents the one-time API key response nested in CreateClientResponse.
type IssuedClientKeySummary struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Key       string    `json:"key"`
	CreatedAt time.Time `json:"created_at"`
}

// CreateClientResponse represents the response returned once when a new client and its initial key are created.
type CreateClientResponse struct {
	Client *model.Client           `json:"client"`
	APIKey *IssuedClientKeySummary `json:"api_key"`
}

// CreateAPIKeyResponse represents the response returned once when a new API key is issued for an existing client.
type CreateAPIKeyResponse struct {
	ID        uuid.UUID `json:"id"`
	ClientID  uuid.UUID `json:"client_id"`
	Name      string    `json:"name"`
	Key       string    `json:"key"`
	CreatedAt time.Time `json:"created_at"`
}

// RegisterAdminRoutes registers the administrator-protected endpoints for client and key lifecycle management.
func RegisterAdminRoutes(mux *http.ServeMux, repo AdminRepository, logger *slog.Logger) {
	mux.HandleFunc("POST /api/v1/admin/clients", CreateClientHandler(repo, logger))
	mux.HandleFunc("POST /api/v1/admin/clients/{client_id}/api-keys", CreateClientAPIKeyHandler(repo, logger))
	mux.HandleFunc("DELETE /api/v1/admin/api-keys/{key_id}", RevokeAPIKeyHandler(repo, logger))
}

// CreateClientHandler handles POST /api/v1/admin/clients to create a client and issue its initial API key.
func CreateClientHandler(repo AdminRepository, logger *slog.Logger) http.HandlerFunc {
	if logger == nil {
		logger = slog.Default()
	}

	return func(w http.ResponseWriter, r *http.Request) {
		var req CreateClientRequest
		if !decodeSingleJSON(w, r, &req) {
			return
		}

		name := strings.TrimSpace(req.Name)
		if name == "" {
			writeError(w, http.StatusBadRequest, "validation failed: name must not be empty")
			return
		}
		if utf8.RuneCountInString(name) > model.MaxClientNameLength {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("validation failed: name must not exceed %d characters", model.MaxClientNameLength))
			return
		}

		keyID, fullKey, keyHash, err := GenerateClientAPIKey()
		if err != nil {
			logger.Error("failed to generate client api key", slog.String("error", err.Error()))
			writeError(w, http.StatusInternalServerError, "failed to create client")
			return
		}

		client, apiKey, err := repo.CreateClientWithKey(r.Context(), name, keyID, model.DefaultInitialAPIKeyName, keyHash)
		if err != nil {
			logger.Error("failed to create client", slog.String("error", err.Error()))
			writeError(w, http.StatusInternalServerError, "failed to create client")
			return
		}

		writeJSON(w, http.StatusCreated, CreateClientResponse{
			Client: client,
			APIKey: &IssuedClientKeySummary{
				ID:        apiKey.ID,
				Name:      apiKey.Name,
				Key:       fullKey,
				CreatedAt: apiKey.CreatedAt,
			},
		})
	}
}

// CreateClientAPIKeyHandler handles POST /api/v1/admin/clients/{client_id}/api-keys to issue a new key for an existing client.
func CreateClientAPIKeyHandler(repo AdminRepository, logger *slog.Logger) http.HandlerFunc {
	if logger == nil {
		logger = slog.Default()
	}

	return func(w http.ResponseWriter, r *http.Request) {
		clientID, err := uuid.Parse(r.PathValue("client_id"))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid client id: must be a valid UUID")
			return
		}

		var req CreateAPIKeyRequest
		if !decodeSingleJSON(w, r, &req) {
			return
		}

		name := strings.TrimSpace(req.Name)
		if name == "" {
			writeError(w, http.StatusBadRequest, "validation failed: name must not be empty")
			return
		}
		if utf8.RuneCountInString(name) > model.MaxAPIKeyNameLength {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("validation failed: name must not exceed %d characters", model.MaxAPIKeyNameLength))
			return
		}

		keyID, fullKey, keyHash, err := GenerateClientAPIKey()
		if err != nil {
			logger.Error("failed to generate client api key", slog.String("error", err.Error()))
			writeError(w, http.StatusInternalServerError, "failed to create api key")
			return
		}

		apiKey, err := repo.CreateAPIKey(r.Context(), clientID, keyID, name, keyHash)
		if err != nil {
			if errors.Is(err, store.ErrClientNotFound) {
				writeError(w, http.StatusNotFound, "client not found")
				return
			}
			logger.Error("failed to create api key", slog.String("client_id", clientID.String()), slog.String("error", err.Error()))
			writeError(w, http.StatusInternalServerError, "failed to create api key")
			return
		}

		writeJSON(w, http.StatusCreated, CreateAPIKeyResponse{
			ID:        apiKey.ID,
			ClientID:  apiKey.ClientID,
			Name:      apiKey.Name,
			Key:       fullKey,
			CreatedAt: apiKey.CreatedAt,
		})
	}
}

// RevokeAPIKeyHandler handles DELETE /api/v1/admin/api-keys/{key_id} to revoke an existing API key.
func RevokeAPIKeyHandler(repo AdminRepository, logger *slog.Logger) http.HandlerFunc {
	if logger == nil {
		logger = slog.Default()
	}

	return func(w http.ResponseWriter, r *http.Request) {
		keyID, err := uuid.Parse(r.PathValue("key_id"))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid api key id: must be a valid UUID")
			return
		}

		if err := repo.RevokeAPIKey(r.Context(), keyID); err != nil {
			if errors.Is(err, store.ErrAPIKeyNotFound) {
				writeError(w, http.StatusNotFound, "api key not found")
				return
			}
			logger.Error("failed to revoke api key", slog.String("key_id", keyID.String()), slog.String("error", err.Error()))
			writeError(w, http.StatusInternalServerError, "failed to revoke api key")
			return
		}

		w.WriteHeader(http.StatusNoContent)
	}
}
