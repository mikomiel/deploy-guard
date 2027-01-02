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

func (r *stubReader) ListQueue(context.Context) ([]store.Request, error) {
	if r.err != nil {
		return nil, r.err
	}
	return []store.Request{{ID: "req-q", TargetKey: "svc-a"}}, nil
}

func (r *stubReader) ListActive(context.Context) ([]store.Request, error) {
	if r.err != nil {
		return nil, r.err
	}
	return []store.Request{{ID: "req-1", TargetKey: "svc-a"}}, nil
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
	return delivery.Document{
		Schema: delivery.SchemaVersion, GeneratedAt: time.Now().UTC().Format(time.RFC3339), OK: true,
		Targets: map[string]delivery.TargetStatus{
			"svc-a": {ReadState: delivery.ReadStateOK, Releases: map[string]delivery.ReleaseStatus{}, Automation: delivery.AutomationState{Mode: delivery.AutomationManual}},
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

func issueCert(t *testing.T, dir, fileStem, cn string, ca *x509.Certificate, caKey *ecdsa.PrivateKey, isServer bool) certPair {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature,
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
	srvPair := issueCert(t, dir, "daemon", "daemon", ca, caKey, true)
	agentPair := issueCert(t, dir, "agent-caller", "agent-caller", ca, caKey, false)
	unknownPair := issueCert(t, dir, "unlisted-caller", "unlisted-caller", ca, caKey, false)
	untrustedPair := issueCert(t, dir, "untrusted-caller", "agent-caller", otherCA, otherCAKey, false)

	reloader, err := secrets.NewTLSReloader(secrets.TLSConfigSpec{
		CertFile: srvPair.certFile, KeyFile: srvPair.keyFile, CAFile: caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	reader := &stubReader{}
	srv, err := api.NewServer(reloader, reader, map[string]string{
		"agent-caller": config.ClientRoleAgent,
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

	// 4. Authorized client reads all 4 endpoints.
	agentClient, err := api.NewClient(api.ClientConfig{
		Addr: addr, ServerName: "localhost", CertFile: agentPair.certFile, KeyFile: agentPair.keyFile, CAFile: caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	if st, err := agentClient.Status(ctx); err != nil || !st.Healthy || st.Caller.Role != config.ClientRoleAgent {
		t.Fatalf("Status = (%+v, %v)", st, err)
	}
	if q, err := agentClient.Queue(ctx); err != nil || len(q.Queue) != 1 || len(q.Active) != 1 {
		t.Fatalf("Queue = (%+v, %v)", q, err)
	}
	if d, err := agentClient.Decisions(ctx, "svc-a", 10); err != nil || len(d.Decisions) != 1 {
		t.Fatalf("Decisions = (%+v, %v)", d, err)
	}
	if doc, err := agentClient.Delivery(ctx); err != nil || doc.Schema != delivery.SchemaVersion {
		t.Fatalf("Delivery = (%+v, %v)", doc, err)
	}

	// 5. Non-GET method is refused with 405 Method Not Allowed.
	cr, err := secrets.NewTLSReloader(secrets.TLSConfigSpec{CertFile: agentPair.certFile, KeyFile: agentPair.keyFile, CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	rawAgent := &http.Client{Transport: &http.Transport{Proxy: nil, TLSClientConfig: cr.ClientTLSConfig("localhost")}}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+api.PathQueue, nil)
	if resp, err := rawAgent.Do(req); err != nil {
		t.Fatal(err)
	} else {
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("POST /v1/queue status = %d, want 405", resp.StatusCode)
		}
	}

	// 6. State read failure returns 503 unavailable, never an empty result.
	reader.err = errors.New("database unreachable")
	if _, err := agentClient.Status(ctx); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("failed Status err = %v, want HTTP 503", err)
	}
	if _, err := agentClient.Queue(ctx); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("failed Queue err = %v, want HTTP 503", err)
	}
	if _, err := agentClient.Decisions(ctx, "", 10); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("failed Decisions err = %v, want HTTP 503", err)
	}
	if _, err := agentClient.Delivery(ctx); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("failed Delivery err = %v, want HTTP 503", err)
	}
}
