// Package api implements the read-only mutual-TLS HTTPS API and client for
// inspecting deploy-guard daemon status, queue state, decision records, and
// delivery-status.v1 projections. Write endpoints are intentionally absent.
package api

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/delivery"
	"github.com/mikomiel/deploy-guard/internal/secrets"
	"github.com/mikomiel/deploy-guard/internal/store"
)

const (
	PathStatus    = "/v1/status"
	PathQueue     = "/v1/queue"
	PathDecisions = "/v1/decisions"
	PathDelivery  = "/v1/delivery"

	defaultDecisionLimit = 100
	maxDecisionLimit     = 500
	maxResponseBytes     = 4 << 20
)

// Caller identifies the authenticated mutual-TLS client and its assigned role.
type Caller struct {
	Identity string `json:"identity"`
	Role     string `json:"role"`
}

// StatusResponse wraps daemon status with the authenticated caller identity.
type StatusResponse struct {
	Caller           Caller              `json:"caller"`
	Healthy          bool                `json:"healthy"`
	NeedsReconcile   bool                `json:"needs_reconcile"`
	QueueDepth       int                 `json:"queue_depth"`
	RunningCount     int                 `json:"running_count"`
	UncertainCount   int                 `json:"uncertain_count"`
	ActiveRequestIDs []string            `json:"active_request_ids"`
	Reservations     []store.Reservation `json:"reservations"`
}

// QueueResponse returns queued and active requests.
type QueueResponse struct {
	Queue  []store.Request `json:"queue"`
	Active []store.Request `json:"active"`
}

// DecisionsResponse returns persisted decision records (newest first).
type DecisionsResponse struct {
	Decisions []store.DecisionRecord `json:"decisions"`
}

// StatusView mirrors the read-only fields exposed from Coordinator.Snapshot.
type StatusView struct {
	Healthy          bool
	NeedsReconcile   bool
	QueueDepth       int
	RunningCount     int
	UncertainCount   int
	ActiveRequestIDs []string
	Reservations     []store.Reservation
}

// StateReader provides read-only daemon state. Any error fails the HTTP call
// closed with 503 Service Unavailable rather than returning an empty payload.
type StateReader interface {
	ReadStatus(ctx context.Context) (StatusView, error)
	ListQueue(ctx context.Context) ([]store.Request, error)
	ListActive(ctx context.Context) ([]store.Request, error)
	ListQueueForCaller(ctx context.Context, callerID string) ([]store.Request, error)
	ListActiveForCaller(ctx context.Context, callerID string) ([]store.Request, error)
	ListDecisions(ctx context.Context, targetKey string, limit int) ([]store.DecisionRecord, error)
	DeliveryStatus(ctx context.Context) (delivery.Document, error)
}

// Server serves the read-only mutual-TLS HTTPS API.
type Server struct {
	srv            *http.Server
	reloader       *secrets.TLSReloader
	reader         StateReader
	allowedClients map[string]string
}

// NewServer validates inputs and constructs a read-only mTLS Server.
func NewServer(reloader *secrets.TLSReloader, reader StateReader, allowedClients map[string]string) (*Server, error) {
	if reloader == nil {
		return nil, errors.New("api: TLS reloader is required")
	}
	if reader == nil {
		return nil, errors.New("api: state reader is required")
	}
	if len(allowedClients) == 0 {
		return nil, errors.New("api: allowed_clients must not be empty")
	}
	clients := make(map[string]string, len(allowedClients))
	for id, role := range allowedClients {
		if id == "" || (role != config.ClientRoleAgent && role != config.ClientRoleOperator) {
			return nil, fmt.Errorf("api: invalid allowed_clients entry (%q, %q)", id, role)
		}
		clients[id] = role
	}
	s := &Server{
		reloader:       reloader,
		reader:         reader,
		allowedClients: maps.Clone(clients),
	}
	s.srv = &http.Server{
		Handler:           s.handler(),
		TLSConfig:         reloader.ServerTLSConfig(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	return s, nil
}

// Serve accepts TLS 1.3 mTLS connections on ln until ctx is canceled or ln fails.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	errCh := make(chan error, 1)
	go func() {
		errCh <- s.srv.ServeTLS(ln, "", "")
	}()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.srv.Shutdown(shutCtx)
		err := <-errCh
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func (s *Server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(PathStatus, s.handleStatus)
	mux.HandleFunc(PathQueue, s.handleQueue)
	mux.HandleFunc(PathDecisions, s.handleDecisions)
	mux.HandleFunc(PathDelivery, s.handleDelivery)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSONError(w, http.StatusMethodNotAllowed, "read-only API allows GET only")
			return
		}
		caller, ok := s.authenticate(r)
		if !ok {
			writeJSONError(w, http.StatusForbidden, "client certificate identity is not authorized")
			return
		}
		ctx := context.WithValue(r.Context(), callerKey{}, caller)
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

type callerKey struct{}

func callerFrom(ctx context.Context) Caller {
	c, _ := ctx.Value(callerKey{}).(Caller)
	return c
}

func (s *Server) authenticate(r *http.Request) (Caller, bool) {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
		return Caller{}, false
	}
	leaf := r.TLS.VerifiedChains[0][0]
	return matchClientCert(leaf, s.allowedClients)
}

func matchClientCert(leaf *x509.Certificate, allowed map[string]string) (Caller, bool) {
	candidates := make([]string, 0, 1+len(leaf.DNSNames)+len(leaf.URIs))
	if leaf.Subject.CommonName != "" {
		candidates = append(candidates, leaf.Subject.CommonName)
	}
	candidates = append(candidates, leaf.DNSNames...)
	for _, u := range leaf.URIs {
		candidates = append(candidates, u.String())
	}
	var matched Caller
	found := false
	for _, id := range candidates {
		role, ok := allowed[id]
		if !ok {
			continue
		}
		if found && matched.Role != role {
			// Ambiguous multi-identity cert spanning conflicting roles fails closed.
			return Caller{}, false
		}
		if !found {
			matched = Caller{Identity: id, Role: role}
			found = true
		}
	}
	return matched, found
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	st, err := s.reader.ReadStatus(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "state unavailable: "+err.Error())
		return
	}
	caller := callerFrom(r.Context())
	activeIDs := []string{}
	res := []store.Reservation{}
	if caller.Role == config.ClientRoleOperator {
		if st.ActiveRequestIDs != nil {
			activeIDs = st.ActiveRequestIDs
		}
		if st.Reservations != nil {
			res = st.Reservations
		}
	}
	writeJSON(w, http.StatusOK, StatusResponse{
		Caller:           caller,
		Healthy:          st.Healthy,
		NeedsReconcile:   st.NeedsReconcile,
		QueueDepth:       st.QueueDepth,
		RunningCount:     st.RunningCount,
		UncertainCount:   st.UncertainCount,
		ActiveRequestIDs: activeIDs,
		Reservations:     res,
	})
}

func (s *Server) handleQueue(w http.ResponseWriter, r *http.Request) {
	caller := callerFrom(r.Context())
	var (
		queue  []store.Request
		active []store.Request
		err    error
	)
	if caller.Role == config.ClientRoleOperator {
		queue, err = s.reader.ListQueue(r.Context())
		if err == nil {
			active, err = s.reader.ListActive(r.Context())
		}
	} else {
		// Enforce WHY-010 ownership via non-canceled request_callers rows so joined
		// agents see their requests and canceled original callers lose access.
		queue, err = s.reader.ListQueueForCaller(r.Context(), caller.Identity)
		if err == nil {
			active, err = s.reader.ListActiveForCaller(r.Context(), caller.Identity)
		}
	}
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "queue unavailable: "+err.Error())
		return
	}
	if queue == nil {
		queue = []store.Request{}
	}
	if active == nil {
		active = []store.Request{}
	}
	writeJSON(w, http.StatusOK, QueueResponse{Queue: queue, Active: active})
}

func (s *Server) handleDecisions(w http.ResponseWriter, r *http.Request) {
	if callerFrom(r.Context()).Role != config.ClientRoleOperator {
		writeJSONError(w, http.StatusForbidden, "decisions endpoint requires operator role")
		return
	}
	q := r.URL.Query()
	target := strings.TrimSpace(q.Get("target"))
	limit := defaultDecisionLimit
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > maxDecisionLimit {
			writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("limit must be between 1 and %d", maxDecisionLimit))
			return
		}
		limit = n
	}
	recs, err := s.reader.ListDecisions(r.Context(), target, limit)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "decisions unavailable: "+err.Error())
		return
	}
	if recs == nil {
		recs = []store.DecisionRecord{}
	}
	writeJSON(w, http.StatusOK, DecisionsResponse{Decisions: recs})
}

func (s *Server) handleDelivery(w http.ResponseWriter, r *http.Request) {
	if callerFrom(r.Context()).Role != config.ClientRoleOperator {
		writeJSONError(w, http.StatusForbidden, "delivery endpoint requires operator role")
		return
	}
	doc, err := s.reader.DeliveryStatus(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "delivery status unavailable: "+err.Error())
		return
	}
	if err := delivery.ValidateDocument(doc, time.Now().UTC()); err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "delivery status invalid: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, doc)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "encode response failed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(data)
	_, _ = w.Write([]byte{'\n'})
}

func writeJSONError(w http.ResponseWriter, code int, msg string) {
	data, _ := json.Marshal(map[string]string{"error": msg})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(data)
	_, _ = w.Write([]byte{'\n'})
}
