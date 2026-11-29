package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/google/uuid"

	"pulse/internal/config"
	"pulse/internal/store"
)

const (
	// DefaultReadHeaderTimeout mitigates Slowloris attacks on incoming connections.
	DefaultReadHeaderTimeout = 2 * time.Second
	// DefaultReadTimeout covers the maximum duration for reading the entire request.
	DefaultReadTimeout = 5 * time.Second
	// DefaultWriteTimeout covers the maximum duration before timing out writes of the response.
	DefaultWriteTimeout = 10 * time.Second
	// DefaultIdleTimeout is the maximum amount of time to wait for the next request when keep-alives are enabled.
	DefaultIdleTimeout = 30 * time.Second
	// DefaultShutdownTimeout is the maximum bounded duration allocated for in-flight requests to complete during graceful shutdown.
	DefaultShutdownTimeout = 5 * time.Second
	// DefaultMaxHeaderBytes specifies the maximum size in bytes of HTTP request headers.
	DefaultMaxHeaderBytes = 1 << 20 // 1 MB
)

// responseCapture intercepts header writes and discards default plain-text error bodies,
// enabling the router to substitute uniform JSON error responses.
type responseCapture struct {
	http.ResponseWriter
	statusCode int
}

func (rc *responseCapture) WriteHeader(code int) {
	if rc.statusCode == 0 {
		rc.statusCode = code
	}
}

func (rc *responseCapture) Write(b []byte) (int, error) {
	if rc.statusCode == 0 {
		rc.statusCode = http.StatusOK
	}
	return len(b), nil
}

// RouterConfig configures dependencies and credentials for constructing an API Router.
type RouterConfig struct {
	Logger       *slog.Logger
	MonitorRepo  MonitorRepository
	AdminRepo    AdminRepository
	ClientAuth   ClientAuthenticator
	ReadyChecker ReadyChecker
	AdminKey     string
}

// Router wraps http.ServeMux to guarantee consistent JSON error formatting for 404 Not Found
// and 405 Method Not Allowed responses across the entire API surface, and enforces strict
// authentication boundaries:
//   - /healthz and /readyz are public
//   - /api/v1/admin/* requires PULSE_ADMIN_KEY
//   - all other /api/v1/* routes require a valid, active client API key stored in PostgreSQL
type Router struct {
	mux          *http.ServeMux
	logger       *slog.Logger
	adminKeyHash [32]byte
	hasAdminKey  bool
	clientAuth   ClientAuthenticator
}

// NewRouter constructs a configured HTTP router with explicit admin and client authentication boundaries.
func NewRouter(cfg RouterConfig) http.Handler {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", HealthzHandler())
	mux.HandleFunc("GET /readyz", ReadyzHandler(cfg.ReadyChecker))

	if cfg.AdminRepo != nil {
		RegisterAdminRoutes(mux, cfg.AdminRepo, logger)
	}
	if cfg.MonitorRepo != nil {
		RegisterMonitorRoutes(mux, cfg.MonitorRepo, logger)
	}

	var adminKeyHash [32]byte
	var hasAdminKey bool
	if len(cfg.AdminKey) >= config.MinAdminKeyLength {
		adminKeyHash = sha256.Sum256([]byte(cfg.AdminKey))
		hasAdminKey = true
	}

	return &Router{
		mux:          mux,
		logger:       logger,
		adminKeyHash: adminKeyHash,
		hasAdminKey:  hasAdminKey,
		clientAuth:   cfg.ClientAuth,
	}
}

func (rt *Router) authenticateAdmin(r *http.Request) bool {
	if !rt.hasAdminKey {
		return false
	}

	token, ok := ExtractBearerToken(r)
	if !ok {
		return false
	}

	suppliedHash := sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(suppliedHash[:], rt.adminKeyHash[:]) == 1
}

func (rt *Router) authenticateClient(r *http.Request) (uuid.UUID, int, string) {
	token, ok := ExtractBearerToken(r)
	if !ok {
		return uuid.Nil, http.StatusUnauthorized, "unauthorized"
	}

	keyID, err := ParseClientAPIKey(token)
	if err != nil {
		return uuid.Nil, http.StatusUnauthorized, "unauthorized"
	}

	if rt.clientAuth == nil {
		rt.logger.Error("client authentication store is not configured")
		return uuid.Nil, http.StatusServiceUnavailable, "authentication service unavailable"
	}

	authKey, err := rt.clientAuth.GetActiveAPIKeyByID(r.Context(), keyID)
	if err != nil {
		if errors.Is(err, store.ErrAPIKeyNotFound) {
			return uuid.Nil, http.StatusUnauthorized, "unauthorized"
		}
		rt.logger.Error("client authentication lookup failed", slog.String("error", err.Error()))
		return uuid.Nil, http.StatusServiceUnavailable, "authentication service unavailable"
	}

	suppliedHash := sha256.Sum256([]byte(token))
	if authKey == nil || len(authKey.KeyHash) != sha256.Size || authKey.ClientID == uuid.Nil {
		return uuid.Nil, http.StatusUnauthorized, "unauthorized"
	}
	if subtle.ConstantTimeCompare(suppliedHash[:], authKey.KeyHash) != 1 {
		return uuid.Nil, http.StatusUnauthorized, "unauthorized"
	}

	return authKey.ClientID, 0, ""
}

// ServeHTTP dispatches requests to registered routes or produces standard JSON error responses.
// It intercepts /api/v1/admin/* for administrator key authentication and all other /api/v1/*
// routes for PostgreSQL-backed per-client API key authentication.
func (rt *Router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	cleanedPath := path.Clean(r.URL.Path)

	if cleanedPath == "/api/v1/admin" || strings.HasPrefix(cleanedPath, "/api/v1/admin/") {
		if !rt.authenticateAdmin(r) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
	} else if cleanedPath == "/api/v1" || strings.HasPrefix(cleanedPath, "/api/v1/") {
		clientID, errStatus, errMsg := rt.authenticateClient(r)
		if errStatus != 0 {
			if errStatus == http.StatusUnauthorized {
				w.Header().Set("WWW-Authenticate", "Bearer")
			}
			writeError(w, errStatus, errMsg)
			return
		}
		r = r.WithContext(WithClientID(r.Context(), clientID))
	}

	h, pattern := rt.mux.Handler(r)
	if pattern == "" {
		capture := &responseCapture{ResponseWriter: w}
		h.ServeHTTP(capture, r)

		if capture.statusCode == http.StatusMethodNotAllowed {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}

		writeError(w, http.StatusNotFound, "not found")
		return
	}

	rt.mux.ServeHTTP(w, r)
}

// Server encapsulates the HTTP server, configured timeouts, and graceful shutdown lifecycle.
type Server struct {
	httpServer      *http.Server
	logger          *slog.Logger
	shutdownTimeout time.Duration
	listener        net.Listener
	readyChecker    ReadyChecker
	monitorRepo     MonitorRepository
	adminRepo       AdminRepository
	clientAuth      ClientAuthenticator
	adminKey        string
	customHandler   bool
}

// Option provides functional options for configuring a Server instance.
type Option func(*Server)

func (s *Server) rebuildRouter() {
	if s.customHandler {
		return
	}
	s.httpServer.Handler = NewRouter(RouterConfig{
		Logger:       s.logger,
		MonitorRepo:  s.monitorRepo,
		AdminRepo:    s.adminRepo,
		ClientAuth:   s.clientAuth,
		ReadyChecker: s.readyChecker,
		AdminKey:     s.adminKey,
	})
}

// WithAdminKey configures the administrator Bearer token protecting /api/v1/admin/* routes.
func WithAdminKey(key string) Option {
	return func(s *Server) {
		s.adminKey = key
		s.rebuildRouter()
	}
}

// WithReadyChecker configures the database connectivity checker for the GET /readyz probe.
func WithReadyChecker(checker ReadyChecker) Option {
	return func(s *Server) {
		s.readyChecker = checker
		s.rebuildRouter()
	}
}

// WithMonitorRepository configures the repository for tenant-scoped monitor CRUD routes.
func WithMonitorRepository(repo MonitorRepository) Option {
	return func(s *Server) {
		s.monitorRepo = repo
		s.rebuildRouter()
	}
}

// WithAdminRepository configures the repository for administrator client and API-key routes.
func WithAdminRepository(repo AdminRepository) Option {
	return func(s *Server) {
		s.adminRepo = repo
		s.rebuildRouter()
	}
}

// WithClientAuthenticator configures the PostgreSQL-backed lookup for client Bearer API keys.
func WithClientAuthenticator(auth ClientAuthenticator) Option {
	return func(s *Server) {
		s.clientAuth = auth
		s.rebuildRouter()
	}
}

// WithShutdownTimeout customizes the graceful shutdown deadline timeout.
func WithShutdownTimeout(d time.Duration) Option {
	return func(s *Server) {
		if d > 0 {
			s.shutdownTimeout = d
		}
	}
}

// WithListener sets a custom net.Listener, allowing test suites to inject ephemeral or pre-bound listeners.
func WithListener(ln net.Listener) Option {
	return func(s *Server) {
		s.listener = ln
	}
}

// WithHandler overrides the default HTTP handler.
func WithHandler(h http.Handler) Option {
	return func(s *Server) {
		s.customHandler = true
		s.httpServer.Handler = h
	}
}

// NewServer creates a new HTTP server configured with sensible local-service timeouts.
func NewServer(addr string, logger *slog.Logger, opts ...Option) *Server {
	if logger == nil {
		logger = slog.Default()
	}

	s := &Server{
		logger:          logger,
		shutdownTimeout: DefaultShutdownTimeout,
		httpServer: &http.Server{
			Addr:              addr,
			ReadHeaderTimeout: DefaultReadHeaderTimeout,
			ReadTimeout:       DefaultReadTimeout,
			WriteTimeout:      DefaultWriteTimeout,
			IdleTimeout:       DefaultIdleTimeout,
			MaxHeaderBytes:    DefaultMaxHeaderBytes,
		},
	}

	for _, opt := range opts {
		opt(s)
	}

	if s.httpServer.Handler == nil {
		s.rebuildRouter()
	}

	return s
}

// Run starts listening on the configured address and accepts connections until ctx is canceled,
// at which point it initiates graceful shutdown bounded by the shutdown timeout.
func (s *Server) Run(ctx context.Context) error {
	var ln net.Listener
	var err error

	if s.listener != nil {
		ln = s.listener
	} else {
		ln, err = net.Listen("tcp", s.httpServer.Addr)
		if err != nil {
			return fmt.Errorf("http server failed to listen on %s: %w", s.httpServer.Addr, err)
		}
	}

	return s.Serve(ctx, ln)
}

// Serve serves connections from the given listener until ctx is canceled, then executes
// signal-aware graceful shutdown within the bounded shutdown deadline.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	serverErrCh := make(chan error, 1)

	go func() {
		s.logger.Info("http server listening", slog.String("addr", ln.Addr().String()))
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
		}
		close(serverErrCh)
	}()

	select {
	case err := <-serverErrCh:
		return fmt.Errorf("http server runtime error: %w", err)
	case <-ctx.Done():
		s.logger.Info("shutdown signal received; commencing graceful http server shutdown")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
	defer cancel()

	if shutdownErr := s.httpServer.Shutdown(shutdownCtx); shutdownErr != nil {
		s.logger.Error("http server graceful shutdown failed", slog.String("error", shutdownErr.Error()))
		if closeErr := s.httpServer.Close(); closeErr != nil {
			s.logger.Error("http server force close error", slog.String("error", closeErr.Error()))
		}
		// Ensure Serve goroutine has exited
		<-serverErrCh
		return fmt.Errorf("http server graceful shutdown failed: %w", shutdownErr)
	}

	s.logger.Info("http server shutdown completed gracefully")

	// Ensure Serve goroutine has exited
	if err := <-serverErrCh; err != nil {
		return fmt.Errorf("http server error during shutdown: %w", err)
	}

	return nil
}
