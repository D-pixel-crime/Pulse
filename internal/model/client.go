package model

import (
	"time"

	"github.com/google/uuid"
)

const (
	// MaxClientNameLength matches VARCHAR(255) on clients.name.
	MaxClientNameLength = 255
	// MaxAPIKeyNameLength matches VARCHAR(100) on api_keys.name.
	MaxAPIKeyNameLength = 100
	// DefaultInitialAPIKeyName is assigned to the first key created alongside a new client.
	DefaultInitialAPIKeyName = "default"
)

// Client represents a tenant/client owning monitors and API keys.
type Client struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

// APIKey represents a stored client API key record. KeyHash is never serialized to JSON.
type APIKey struct {
	ID        uuid.UUID  `json:"id"`
	ClientID  uuid.UUID  `json:"client_id"`
	Name      string     `json:"name"`
	KeyHash   []byte     `json:"-"`
	CreatedAt time.Time  `json:"created_at"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
}

// AuthAPIKey contains the minimal active key record needed to verify a presented bearer token.
type AuthAPIKey struct {
	ID       uuid.UUID
	ClientID uuid.UUID
	KeyHash  []byte
}
