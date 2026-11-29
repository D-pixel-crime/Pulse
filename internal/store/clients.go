package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"pulse/internal/model"
)

// CreateClientWithKey atomically creates a new client and its initial API key hash in a single transaction.
// Only the SHA-256 hash of the key is persisted; the plaintext key is never stored.
func (s *Store) CreateClientWithKey(
	ctx context.Context,
	clientName string,
	keyID uuid.UUID,
	keyName string,
	keyHash []byte,
) (*model.Client, *model.APIKey, error) {
	if s == nil || s.pool == nil {
		return nil, nil, errors.New("store pool must not be nil")
	}

	clientName = strings.TrimSpace(clientName)
	if clientName == "" {
		return nil, nil, errors.New("client name must not be empty")
	}
	if utf8.RuneCountInString(clientName) > model.MaxClientNameLength {
		return nil, nil, fmt.Errorf("client name must not exceed %d characters", model.MaxClientNameLength)
	}

	keyName = strings.TrimSpace(keyName)
	if keyName == "" {
		return nil, nil, errors.New("api key name must not be empty")
	}
	if utf8.RuneCountInString(keyName) > model.MaxAPIKeyNameLength {
		return nil, nil, fmt.Errorf("api key name must not exceed %d characters", model.MaxAPIKeyNameLength)
	}

	if keyID == uuid.Nil {
		return nil, nil, errors.New("api key id must not be nil")
	}
	if len(keyHash) != sha256.Size {
		return nil, nil, fmt.Errorf("api key hash must be %d bytes", sha256.Size)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to begin client creation transaction: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			rollbackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = tx.Rollback(rollbackCtx)
		}
	}()

	const insertClientSQL = `
		INSERT INTO clients (id, name)
		VALUES ($1, $2)
		RETURNING id, name, created_at
	`

	var client model.Client
	if err := tx.QueryRow(ctx, insertClientSQL, uuid.New(), clientName).Scan(
		&client.ID,
		&client.Name,
		&client.CreatedAt,
	); err != nil {
		return nil, nil, fmt.Errorf("failed to create client: %w", err)
	}

	const insertAPIKeySQL = `
		INSERT INTO api_keys (id, client_id, name, key_hash)
		VALUES ($1, $2, $3, $4)
		RETURNING id, client_id, name, created_at, revoked_at
	`

	var apiKey model.APIKey
	if err := tx.QueryRow(ctx, insertAPIKeySQL, keyID, client.ID, keyName, keyHash).Scan(
		&apiKey.ID,
		&apiKey.ClientID,
		&apiKey.Name,
		&apiKey.CreatedAt,
		&apiKey.RevokedAt,
	); err != nil {
		return nil, nil, fmt.Errorf("failed to create client api key: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("failed to commit client creation transaction: %w", err)
	}
	committed = true

	return &client, &apiKey, nil
}

// CreateAPIKey issues a new API key hash for an existing client.
// Returns ErrClientNotFound if clientID does not exist.
func (s *Store) CreateAPIKey(
	ctx context.Context,
	clientID, keyID uuid.UUID,
	keyName string,
	keyHash []byte,
) (*model.APIKey, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("store pool must not be nil")
	}
	if clientID == uuid.Nil {
		return nil, errors.New("client_id must not be nil")
	}
	if keyID == uuid.Nil {
		return nil, errors.New("api key id must not be nil")
	}

	keyName = strings.TrimSpace(keyName)
	if keyName == "" {
		return nil, errors.New("api key name must not be empty")
	}
	if utf8.RuneCountInString(keyName) > model.MaxAPIKeyNameLength {
		return nil, fmt.Errorf("api key name must not exceed %d characters", model.MaxAPIKeyNameLength)
	}
	if len(keyHash) != sha256.Size {
		return nil, fmt.Errorf("api key hash must be %d bytes", sha256.Size)
	}

	const insertKeyForExistingClientSQL = `
		INSERT INTO api_keys (id, client_id, name, key_hash)
		SELECT $1, c.id, $3, $4
		FROM clients c
		WHERE c.id = $2
		RETURNING id, client_id, name, created_at, revoked_at
	`

	var apiKey model.APIKey
	if err := s.pool.QueryRow(ctx, insertKeyForExistingClientSQL, keyID, clientID, keyName, keyHash).Scan(
		&apiKey.ID,
		&apiKey.ClientID,
		&apiKey.Name,
		&apiKey.CreatedAt,
		&apiKey.RevokedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrClientNotFound
		}
		return nil, fmt.Errorf("failed to create api key: %w", err)
	}

	return &apiKey, nil
}

// RevokeAPIKey marks an API key as revoked by setting revoked_at without deleting the record.
// Returns ErrAPIKeyNotFound if keyID does not exist.
func (s *Store) RevokeAPIKey(ctx context.Context, keyID uuid.UUID) error {
	if s == nil || s.pool == nil {
		return errors.New("store pool must not be nil")
	}
	if keyID == uuid.Nil {
		return errors.New("api key id must not be nil")
	}

	const revokeSQL = `
		UPDATE api_keys
		SET revoked_at = COALESCE(revoked_at, NOW())
		WHERE id = $1
	`

	tag, err := s.pool.Exec(ctx, revokeSQL, keyID)
	if err != nil {
		return fmt.Errorf("failed to revoke api key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrAPIKeyNotFound
	}

	return nil
}

// GetActiveAPIKeyByID retrieves an unrevoked API key record by UUID for bearer authentication.
// Returns ErrAPIKeyNotFound if the key does not exist or has been revoked.
func (s *Store) GetActiveAPIKeyByID(ctx context.Context, keyID uuid.UUID) (*model.AuthAPIKey, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("store pool must not be nil")
	}
	if keyID == uuid.Nil {
		return nil, ErrAPIKeyNotFound
	}

	const lookupSQL = `
		SELECT id, client_id, key_hash
		FROM api_keys
		WHERE id = $1
		  AND revoked_at IS NULL
	`

	var key model.AuthAPIKey
	if err := s.pool.QueryRow(ctx, lookupSQL, keyID).Scan(
		&key.ID,
		&key.ClientID,
		&key.KeyHash,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrAPIKeyNotFound
		}
		return nil, fmt.Errorf("failed to look up api key: %w", err)
	}

	return &key, nil
}
