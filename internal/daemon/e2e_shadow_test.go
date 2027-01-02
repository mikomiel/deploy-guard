package daemon_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/api"
	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/daemon"
	"github.com/mikomiel/deploy-guard/internal/delivery"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func writeTestPEM(t *testing.T, path, typ string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

func makeE2ECerts(t *testing.T, dir string) (srvCrt, srvKey, opCrt, opKey, agCrt, agKey, caFile string) {
	t.Helper()
	caK, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "e2e-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign, IsCA: true, BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caK.PublicKey, caK)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caFile = filepath.Join(dir, "ca.crt")
	writeTestPEM(t, caFile, "CERTIFICATE", caDER)

	issue := func(stem, cn string, isServer bool) (string, string) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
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
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caK)
		if err != nil {
			t.Fatal(err)
		}
		kDER, err := x509.MarshalECPrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		cf := filepath.Join(dir, stem+".crt")
		kf := filepath.Join(dir, stem+".key")
		writeTestPEM(t, cf, "CERTIFICATE", der)
		writeTestPEM(t, kf, "EC PRIVATE KEY", kDER)
		return cf, kf
	}
	srvCrt, srvKey = issue("srv", "daemon", true)
	opCrt, opKey = issue("op", "op-caller", false)
	agCrt, agKey = issue("ag", "agent-caller", false)
	return srvCrt, srvKey, opCrt, opKey, agCrt, agKey, caFile
}

// TestE2EShadowDaemonMTLSAndRestart verifies an end-to-end synthetic-driver
// shadow daemon: plan runs, readable shadow decisions persist and are served
// over TLS 1.3 mTLS with WHY-010 role checks, zero run/stop calls happen before
// or after restart/reconcile, and no shadow events grow the queue.
func TestE2EShadowDaemonMTLSAndRestart(t *testing.T) {
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	logFile := filepath.Join(dir, "driver.log")
	stateDir := filepath.Join(dir, "state")
	walPath := filepath.Join(dir, "wal", "events.jsonl")
	dbPath := filepath.Join(dir, "state.db")
	srvCrt, srvKey, opCrt, opKey, agCrt, agKey, caFile := makeE2ECerts(t, dir)

	probeLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probeLn.Addr().String()
	_ = probeLn.Close()

	argsJSON, _ := json.Marshal([]string{"-test.run=^TestSyntheticDriverHelper$"})
	envJSON, _ := json.Marshal([]string{"DEPLOY_GUARD_SYNTH_HELPER", "SYNTH_MODE", "SYNTH_LOG_FILE"})
	cfgPath := filepath.Join(dir, "deploy-guard.toml")
	cfgText := fmt.Sprintf(`
version = 1
state_dir = %q
wal_path = %q

[store]
driver = "sqlite"
sqlite_path = %q

[api]
listen = %q
cert_file = %q
key_file = %q
ca_file = %q

[api.allowed_clients]
"op-caller" = "operator"
"agent-caller" = "agent"

[[targets]]
name = "svc-shadow-e2e"
driver_command = %q
driver_args = %s
allowed_env = %s
resources = ["host:app-01.example.test"]

[targets.trigger]
kind = "periodic_plan"
interval = "200ms"
`, stateDir, walPath, dbPath, addr, srvCrt, srvKey, caFile, exe, string(argsJSON), string(envJSON))
	if err := os.WriteFile(cfgPath, []byte(cfgText), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("DEPLOY_GUARD_SYNTH_HELPER", "1")
	t.Setenv("SYNTH_MODE", "ok")
	t.Setenv("SYNTH_LOG_FILE", logFile)

	runOnce := func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ready := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- daemon.RunDaemon(ctx, daemon.RunOptions{
				ConfigPath:        cfgPath,
				SupervisorCommand: exe,
				SupervisorArgs:    []string{"-test.run=^TestDaemonSupervisorHelper$"},
				SupervisorEnv:     []string{"DEPLOY_GUARD_SUP_HELPER=1"},
				PollInterval:      25 * time.Millisecond,
				OnReady: func(context.Context, config.Config, *daemon.Coordinator, *store.Store, *wal.Log, *daemon.ConfigResolver) error {
					close(ready)
					return nil
				},
			})
		}()
		select {
		case <-ready:
		case err := <-done:
			t.Fatalf("daemon exited before ready: %v", err)
		case <-time.After(10 * time.Second):
			cancel()
			t.Fatal("timed out waiting for daemon ready")
		}

		opClient, err := api.NewClient(api.ClientConfig{
			Addr: addr, ServerName: "localhost", CertFile: opCrt, KeyFile: opKey, CAFile: caFile,
		})
		if err != nil {
			t.Fatal(err)
		}
		agClient, err := api.NewClient(api.ClientConfig{
			Addr: addr, ServerName: "localhost", CertFile: agCrt, KeyFile: agKey, CAFile: caFile,
		})
		if err != nil {
			t.Fatal(err)
		}

		deadline := time.Now().Add(8 * time.Second)
		var foundShadow bool
		for time.Now().Before(deadline) {
			decs, err := opClient.Decisions(ctx, "svc-shadow-e2e", 10)
			if err == nil && len(decs.Decisions) > 0 && decs.Decisions[0].Mode == config.TargetModeShadow && decs.Decisions[0].Decision == string(daemon.DecisionEnqueue) {
				foundShadow = true
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !foundShadow {
			cancel()
			<-done
			t.Fatal("expected shadow enqueue decision via mTLS /v1/decisions")
		}
		if st, err := opClient.Status(ctx); err != nil || !st.Healthy || st.QueueDepth == nil || *st.QueueDepth != 0 {
			t.Fatalf("status = (%+v, %v), want healthy empty queue", st, err)
		}
		if doc, err := opClient.Delivery(ctx); err != nil || !doc.OK || doc.Targets["svc-shadow-e2e"].Automation.Mode != delivery.AutomationManual {
			t.Fatalf("delivery = (%+v, %v), want valid ok=true manual shadow document", doc, err)
		}
		if _, err := agClient.Decisions(ctx, "svc-shadow-e2e", 10); err == nil || !strings.Contains(err.Error(), "403") {
			t.Fatalf("agent /v1/decisions err = %v, want HTTP 403", err)
		}
		if _, err := agClient.Delivery(ctx); err == nil || !strings.Contains(err.Error(), "403") {
			t.Fatalf("agent /v1/delivery err = %v, want HTTP 403", err)
		}

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("daemon exit: %v", err)
		}
	}

	// Run twice to verify restart + reconcile never calls run/stop in shadow mode.
	runOnce()
	runOnce()

	logData, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.TrimSpace(string(logData))
	if !strings.Contains(lines, `"verb":"plan"`) {
		t.Fatalf("expected synthetic driver plan calls in %s, got:\n%s", logFile, lines)
	}
	if strings.Contains(lines, `"verb":"run"`) || strings.Contains(lines, `"verb":"stop"`) {
		t.Fatalf("shadow daemon unexpectedly called run or stop:\n%s", lines)
	}
}
