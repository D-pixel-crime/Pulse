package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"pulse/internal/model"
)

const (
	// ClientAPIKeyPrefix is the required prefix for all issued client API keys.
	ClientAPIKeyPrefix = "pulse_"
	// ClientAPIKeySecretBytes is the number of cryptographically random bytes in a client API key secret.
	ClientAPIKeySecretBytes = 32
)

type contextKey string

const clientIDContextKey contextKey = "pulse_client_id"

// ClientAuthenticator defines the lookup contract for validating active client API keys.
type ClientAuthenticator interface {
	GetActiveAPIKeyByID(ctx context.Context, keyID uuid.UUID) (*model.AuthAPIKey, error)
}

// WithClientID returns a copy of ctx containing the authenticated client ID.
func WithClientID(ctx context.Context, clientID uuid.UUID) context.Context {
	return context.WithValue(ctx, clientIDContextKey, clientID)
}

// ClientIDFromContext extracts the authenticated client ID from ctx.
func ClientIDFromContext(ctx context.Context) (uuid.UUID, bool) {
	if ctx == nil {
		return uuid.Nil, false
	}
	id, ok := ctx.Value(clientIDContextKey).(uuid.UUID)
	return id, ok && id != uuid.Nil
}

// GenerateClientAPIKey creates a new API key UUID, a cryptographically random 32-byte hex secret,
// the full one-time token in `pulse_<key-uuid>_<secret>` format, and its SHA-256 digest.
func GenerateClientAPIKey() (uuid.UUID, string, []byte, error) {
	keyID, err := uuid.NewRandom()
	if err != nil {
		return uuid.Nil, "", nil, fmt.Errorf("failed to generate api key uuid: %w", err)
	}
	secret := make([]byte, ClientAPIKeySecretBytes)
	if _, err := io.ReadFull(rand.Reader, secret); err != nil {
		return uuid.Nil, "", nil, fmt.Errorf("failed to generate random key secret: %w", err)
	}

	fullKey := fmt.Sprintf("%s%s_%s", ClientAPIKeyPrefix, keyID.String(), hex.EncodeToString(secret))
	sum := sha256.Sum256([]byte(fullKey))
	return keyID, fullKey, sum[:], nil
}

// ParseClientAPIKey parses and validates the `pulse_<key-uuid>_<secret>` token structure,
// returning the embedded key UUID without logging or exposing the secret.
func ParseClientAPIKey(token string) (uuid.UUID, error) {
	if !strings.HasPrefix(token, ClientAPIKeyPrefix) {
		return uuid.Nil, errors.New("invalid api key prefix")
	}

	rest := token[len(ClientAPIKeyPrefix):]
	sep := strings.IndexByte(rest, '_')
	if sep <= 0 || sep >= len(rest)-1 {
		return uuid.Nil, errors.New("invalid api key format")
	}

	keyIDStr := rest[:sep]
	secretHex := rest[sep+1:]

	if len(keyIDStr) != 36 {
		return uuid.Nil, errors.New("invalid api key uuid length")
	}
	keyID, err := uuid.Parse(keyIDStr)
	if err != nil || keyID == uuid.Nil || !strings.EqualFold(keyID.String(), keyIDStr) {
		return uuid.Nil, errors.New("invalid api key uuid")
	}

	if len(secretHex) != ClientAPIKeySecretBytes*2 {
		return uuid.Nil, errors.New("invalid api key secret length")
	}
	if _, err := hex.DecodeString(secretHex); err != nil {
		return uuid.Nil, errors.New("invalid api key secret encoding")
	}

	return keyID, nil
}

// ExtractBearerToken reads exactly one Authorization: Bearer <token> header from r.
func ExtractBearerToken(r *http.Request) (string, bool) {
	var authHeaders []string
	for k, v := range r.Header {
		if strings.EqualFold(k, "Authorization") {
			authHeaders = append(authHeaders, v...)
		}
	}
	if len(authHeaders) != 1 {
		return "", false
	}

	parts := strings.Fields(authHeaders[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" {
		return "", false
	}
	return parts[1], true
}

func requireAuthenticatedClientID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	clientID, ok := ClientIDFromContext(r.Context())
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return uuid.Nil, false
	}
	return clientID, true
}

func decodeSingleJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		writeError(w, http.StatusBadRequest, "Content-Type must be application/json")
		return false
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusBadRequest, "Content-Type must be application/json")
		return false
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodySize)

	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeError(w, http.StatusBadRequest, "request body exceeds maximum allowed size")
			return false
		}
		if errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, "request body cannot be empty")
			return false
		}
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON payload: %v", err))
		return false
	}

	var trailing any
	if err := dec.Decode(&trailing); err != nil {
		if !errors.Is(err, io.EOF) {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				writeError(w, http.StatusBadRequest, "request body exceeds maximum allowed size")
				return false
			}
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON payload: %v", err))
			return false
		}
	} else {
		writeError(w, http.StatusBadRequest, "request body must contain only a single JSON object")
		return false
	}

	return true
}
