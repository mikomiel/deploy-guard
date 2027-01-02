package api_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/api"
	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/delivery"
	"github.com/mikomiel/deploy-guard/internal/secrets"
	"github.com/mikomiel/deploy-guard/internal/store"
)

type stubReader struct {
	err error
}

func (r *stubReader) ReadStatus(context.Context) (api.StatusView, error) {
	if r.err != nil {
		return api.StatusView{}, r.err
	}
	return api.StatusView{Healthy: true, QueueDepth: 2, RunningCount: 1, ActiveRequestIDs: []string{"req-1"}}, nil
}

func (r *stubReader) ReadQueue(context.Context) (api.QueueResponse, error) {
	if r.err != nil {
		return api.QueueResponse{}, r.err
	}
	return api.QueueResponse{
		Queue: []store.Request{
			{ID: "req-agent", CallerID: "agent-caller", TargetKey: "svc-a"},
			{ID: "req-other", CallerID: "other-caller", TargetKey: "svc-b"},
		},
		Active: []store.Request{
			{ID: "req-agent", CallerID: "agent-caller", TargetKey: "svc-a"},
			{ID: "req-other", CallerID: "other-caller", TargetKey: "svc-b"},
		},
	}, nil
}

func (r *stubReader) ReadQueueForCaller(_ context.Context, callerID string) (api.QueueResponse, error) {
	if r.err != nil {
		return api.QueueResponse{}, r.err
	}
	if callerID == "agent-caller" {
		ts := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)
		joined := []store.Request{{
			ID: "req-joined", CallerID: "original-caller", IdempotencyKey: "secret-idem-key",
			TargetKey: "svc-a", DeployRef: "abcdef1234567890", Reason: "driver stderr secret detail",
			CreatedAt: ts, UpdatedAt: ts.Add(time.Minute),
		}}
		return api.QueueResponse{Queue: joined, Active: joined}, nil
	}
	return api.QueueResponse{}, nil
}

func (r *stubReader) ListDecisions(context.Context, string, int) ([]store.DecisionRecord, error) {
	if r.err != nil {
		return nil, r.err
	}
	return []store.DecisionRecord{{Seq: 1, Target: "svc-a", Mode: "shadow", Decision: "defer", Reason: "waiting"}}, nil
}

func (r *stubReader) DeliveryStatus(context.Context) (delivery.Document, error) {
	if r.err != nil {
		return delivery.Document{}, r.err
	}
	off := false
	return delivery.Document{
		Schema: delivery.SchemaVersion, GeneratedAt: time.Now().UTC().Format(time.RFC3339), OK: true,
		Targets: map[string]delivery.TargetStatus{
			"svc-a": {
				ReadState: delivery.ReadStateOK,
				Releases:  map[string]delivery.ReleaseStatus{},
				Automation: delivery.AutomationState{
					Mode: delivery.AutomationManual, TimerEnabled: &off, TimerActive: &off,
				},
			},
		},
	}, nil
}

type certPair struct {
	certFile string
	keyFile  string
}

func makeCA(t *testing.T, dir, name string) (*x509.Certificate, *ecdsa.PrivateKey, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, name+".crt")
	writePEM(t, caFile, "CERTIFICATE", der)
	return cert, key, caFile
}

func issueCert(t *testing.T, dir, fileStem, cn string, dnsNames []string, ca *x509.Certificate, caKey *ecdsa.PrivateKey, isServer bool) certPair {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature,
		DNSNames: dnsNames,
	}
	if isServer {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.DNSNames = []string{"localhost"}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	} else {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cp := certPair{
		certFile: filepath.Join(dir, fileStem+".crt"),
		keyFile:  filepath.Join(dir, fileStem+".key"),
	}
	writePEM(t, cp.certFile, "CERTIFICATE", der)
	writePEM(t, cp.keyFile, "EC PRIVATE KEY", keyDER)
	return cp
}

func writePEM(t *testing.T, path, typ string, der []byte) {
	t.Helper()
	data := pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestReadOnlyMTLSAPIAuthMethodsAndFailureClosed(t *testing.T) {
	dir := t.TempDir()
	ca, caKey, caFile := makeCA(t, dir, "ca")
	otherCA, otherCAKey, _ := makeCA(t, dir, "other-ca")
	srvPair := issueCert(t, dir, "daemon", "daemon", nil, ca, caKey, true)
	agentPair := issueCert(t, dir, "agent-caller", "agent-caller", nil, ca, caKey, false)
	ambigPair := issueCert(t, dir, "ambig-caller", "agent-caller", []string{"agent-b"}, ca, caKey, false)
	opPair := issueCert(t, dir, "op-caller", "op-caller", nil, ca, caKey, false)
	unknownPair := issueCert(t, dir, "unlisted-caller", "unlisted-caller", nil, ca, caKey, false)
	untrustedPair := issueCert(t, dir, "untrusted-caller", "agent-caller", nil, otherCA, otherCAKey, false)

	reloader, err := secrets.NewTLSReloader(secrets.TLSConfigSpec{
		CertFile: srvPair.certFile, KeyFile: srvPair.keyFile, CAFile: caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	reader := &stubReader{}
	srv, err := api.NewServer(reloader, reader, map[string]string{
		"agent-caller": config.ClientRoleAgent,
		"agent-b":      config.ClientRoleAgent,
		"op-caller":    config.ClientRoleOperator,
	})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("server exit: %v", err)
		}
	}()

	addr := ln.Addr().String()
	// 1. Client without certificate gets no data.
	caPEM, _ := os.ReadFile(caFile)
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	noCertClient := &http.Client{Transport: &http.Transport{
		Proxy:           nil,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: "localhost"},
	}}
	if _, err := noCertClient.Get("https://" + addr + api.PathStatus); err == nil {
		t.Fatal("expected TLS failure for client without certificate")
	}

	// 2. Client with untrusted CA certificate gets no data.
	untrustedClient, err := api.NewClient(api.ClientConfig{
		Addr: addr, ServerName: "localhost", CertFile: untrustedPair.certFile, KeyFile: untrustedPair.keyFile, CAFile: caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := untrustedClient.Status(ctx); err == nil {
		t.Fatal("expected TLS failure for untrusted CA client")
	}

	// 3. Valid CA cert with unlisted identity gets 403 Forbidden.
	unknownClient, err := api.NewClient(api.ClientConfig{
		Addr: addr, ServerName: "localhost", CertFile: unknownPair.certFile, KeyFile: unknownPair.keyFile, CAFile: caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unknownClient.Status(ctx); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("unlisted client err = %v, want HTTP 403", err)
	}
	// 3b. Ambiguous cert matching two distinct same-role identities gets 403.
	ambigClient, err := api.NewClient(api.ClientConfig{
		Addr: addr, ServerName: "localhost", CertFile: ambigPair.certFile, KeyFile: ambigPair.keyFile, CAFile: caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ambigClient.Queue(ctx); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("ambiguous same-role client err = %v, want HTTP 403", err)
	}

	// 4. WHY-010 role/ownership enforcement: agent sees only own queue entries,
	//    redacted IDs/reservations on status, and 403 on decisions; operator sees all.
	agentClient, err := api.NewClient(api.ClientConfig{
		Addr: addr, ServerName: "localhost", CertFile: agentPair.certFile, KeyFile: agentPair.keyFile, CAFile: caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	opClient, err := api.NewClient(api.ClientConfig{
		Addr: addr, ServerName: "localhost", CertFile: opPair.certFile, KeyFile: opPair.keyFile, CAFile: caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	if st, err := agentClient.Status(ctx); err != nil || !st.Healthy || st.Caller.Role != config.ClientRoleAgent ||
		len(st.ActiveRequestIDs) != 0 || st.QueueDepth != nil || st.RunningCount != nil || st.UncertainCount != nil {
		t.Fatalf("agent Status = (%+v, %v), want redacted IDs and omitted global counts", st, err)
	}
	// Check raw agent /v1/queue JSON omits cross-caller IDs, idempotency keys, and raw reason.
	agentReloader, err := secrets.NewTLSReloader(secrets.TLSConfigSpec{CertFile: agentPair.certFile, KeyFile: agentPair.keyFile, CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	rawAgent := &http.Client{Transport: &http.Transport{Proxy: nil, TLSClientConfig: agentReloader.ClientTLSConfig("localhost")}}
	qResp, err := rawAgent.Get("https://" + addr + api.PathQueue)
	if err != nil {
		t.Fatal(err)
	}
	qBody, _ := io.ReadAll(qResp.Body)
	_ = qResp.Body.Close()
	bodyStr := string(qBody)
	if qResp.StatusCode != http.StatusOK || !strings.Contains(bodyStr, "req-joined") {
		t.Fatalf("agent GET /v1/queue = (%d, %s), want 200 with req-joined", qResp.StatusCode, bodyStr)
	}
	for _, forbidden := range []string{"original-caller", "secret-idem-key", "driver stderr secret detail", `"caller_id"`, `"idempotency_key"`, `"reason"`} {
		if strings.Contains(bodyStr, forbidden) {
			t.Fatalf("agent /v1/queue leaked %q in body: %s", forbidden, bodyStr)
		}
	}
	if q, err := agentClient.Queue(ctx); err != nil || len(q.Queue) != 1 || q.Queue[0].ID != "req-joined" ||
		q.Queue[0].TargetKey != "svc-a" || q.Queue[0].DeployRef != "abcdef1234567890" ||
		q.Queue[0].CreatedAt.IsZero() || q.Queue[0].UpdatedAt.IsZero() ||
		q.Queue[0].CallerID != "" || q.Queue[0].IdempotencyKey != "" || q.Queue[0].Reason != "" ||
		len(q.Active) != 1 || q.Active[0].TargetKey != "svc-a" || q.Active[0].DeployRef != "abcdef1234567890" {
		t.Fatalf("agent Queue = (%+v, %v), want projected joined request with target/ref/timestamps preserved", q, err)
	}
	if _, err := agentClient.Decisions(ctx, "svc-a", 10); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("agent Decisions err = %v, want HTTP 403", err)
	}
	if _, err := agentClient.Delivery(ctx); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("agent Delivery err = %v, want HTTP 403", err)
	}
	if st, err := opClient.Status(ctx); err != nil || !st.Healthy || st.Caller.Role != config.ClientRoleOperator ||
		len(st.ActiveRequestIDs) != 1 || st.QueueDepth == nil || *st.QueueDepth != 2 {
		t.Fatalf("operator Status = (%+v, %v), want full active IDs and global counts", st, err)
	}
	if q, err := opClient.Queue(ctx); err != nil || len(q.Queue) != 2 || len(q.Active) != 2 {
		t.Fatalf("operator Queue = (%+v, %v), want all requests", q, err)
	}
	if d, err := opClient.Decisions(ctx, "svc-a", 10); err != nil || len(d.Decisions) != 1 {
		t.Fatalf("operator Decisions = (%+v, %v)", d, err)
	}
	if doc, err := opClient.Delivery(ctx); err != nil || doc.Schema != delivery.SchemaVersion {
		t.Fatalf("operator Delivery = (%+v, %v)", doc, err)
	}

	// 5. Non-GET method is refused with 405 Method Not Allowed.
	cr, err := secrets.NewTLSReloader(secrets.TLSConfigSpec{CertFile: opPair.certFile, KeyFile: opPair.keyFile, CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	rawOp := &http.Client{Transport: &http.Transport{Proxy: nil, TLSClientConfig: cr.ClientTLSConfig("localhost")}}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+api.PathQueue, nil)
	if resp, err := rawOp.Do(req); err != nil {
		t.Fatal(err)
	} else {
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("POST /v1/queue status = %d, want 405", resp.StatusCode)
		}
	}

	// 6. State read failure returns generic 503 unavailable without raw internal error text.
	reader.err = errors.New("database unreachable: secret-dsn")
	for name, fn := range map[string]func() error{
		"Status":    func() error { _, err := opClient.Status(ctx); return err },
		"Queue":     func() error { _, err := opClient.Queue(ctx); return err },
		"Decisions": func() error { _, err := opClient.Decisions(ctx, "", 10); return err },
		"Delivery":  func() error { _, err := opClient.Delivery(ctx); return err },
	} {
		err := fn()
		if err == nil || !strings.Contains(err.Error(), "503") || strings.Contains(err.Error(), "secret-dsn") {
			t.Fatalf("failed %s err = %v, want generic HTTP 503 without internal detail", name, err)
		}
	}

	// 7. NewClient rejects userinfo, path, query, and fragment in address.
	for _, badAddr := range []string{
		"https://user:pass@127.0.0.1:8443",
		"https://127.0.0.1:8443/prefix",
		"https://127.0.0.1:8443?x=1",
		"https://127.0.0.1:8443#frag",
	} {
		if _, err := api.NewClient(api.ClientConfig{
			Addr: badAddr, CertFile: opPair.certFile, KeyFile: opPair.keyFile, CAFile: caFile,
		}); err == nil {
			t.Fatalf("NewClient(%q) succeeded, want rejection", badAddr)
		}
	}

	// 8. Client refuses HTTP redirects instead of forwarding mTLS credentials.
	redirSrv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://"+addr+api.PathStatus, http.StatusFound)
	})}
	redirLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	redirTLS := tls.NewListener(redirLn, reloader.ServerTLSConfig())
	go func() { _ = redirSrv.Serve(redirTLS) }()
	defer func() { _ = redirSrv.Close() }()
	redirClient, err := api.NewClient(api.ClientConfig{
		Addr: redirLn.Addr().String(), ServerName: "localhost", CertFile: opPair.certFile, KeyFile: opPair.keyFile, CAFile: caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := redirClient.Status(ctx); err == nil || !strings.Contains(err.Error(), "302") {
		t.Fatalf("redirect Status err = %v, want HTTP 302 refusal", err)
	}
}
