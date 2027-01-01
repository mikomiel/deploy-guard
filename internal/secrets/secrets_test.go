package secrets_test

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
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/secrets"
)

func generateCA(t *testing.T, cn string) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return cert, key, caPEM
}

func issueLeaf(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, serial int64, dns []string, usage x509.ExtKeyUsage) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		DNSNames:     dns,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestReadSecretSymlinkAndCredentialsDirectory(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "real-secret")
	link := filepath.Join(dir, "secret-link")
	writeFile(t, target, []byte("s3cr3t-value\r\n"))
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	got, err := secrets.ReadSecret(link)
	if err != nil || got != "s3cr3t-value" {
		t.Fatalf("ReadSecret(symlink) = (%q, %v), want (s3cr3t-value, nil)", got, err)
	}

	if _, err := secrets.ReadSecret("relative/secret"); !errors.Is(err, secrets.ErrInvalidPath) {
		t.Fatalf("relative path err = %v, want ErrInvalidPath", err)
	}
	if _, err := secrets.ReadSecret(dir); !errors.Is(err, secrets.ErrNotRegularFile) {
		t.Fatalf("directory err = %v, want ErrNotRegularFile", err)
	}

	emptyPath := filepath.Join(dir, "empty")
	writeFile(t, emptyPath, []byte("\r\n"))
	if _, err := secrets.ReadSecret(emptyPath); !errors.Is(err, secrets.ErrEmptySecret) {
		t.Fatalf("empty err = %v, want ErrEmptySecret", err)
	}

	credDir := filepath.Join(dir, "creds")
	if err := os.Mkdir(credDir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(credDir, "db-dsn"), []byte("postgres://user@host/db\n"))
	t.Setenv("CREDENTIALS_DIRECTORY", credDir)
	val, err := secrets.Resolve(secrets.Source{Credential: "db-dsn", Env: "UNUSED_ENV"})
	if err != nil || val != "postgres://user@host/db" {
		t.Fatalf("Resolve(credential) = (%q, %v)", val, err)
	}
	if _, err := secrets.LoadCredential("../escape"); !errors.Is(err, secrets.ErrInvalidPath) {
		t.Fatalf("traversal err = %v, want ErrInvalidPath", err)
	}
}

func TestTokenSourceLiveReload(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "token")
	writeFile(t, tokFile, []byte("tok-v1\n"))

	ts, err := secrets.NewFileTokenSource(tokFile)
	if err != nil {
		t.Fatalf("NewFileTokenSource: %v", err)
	}
	ctx := context.Background()
	if got, err := ts.Token(ctx); err != nil || got != "tok-v1" {
		t.Fatalf("Token v1 = (%q, %v)", got, err)
	}

	// Atomically rotate via symlink/rename with distinct size.
	nextFile := filepath.Join(dir, "token-next")
	writeFile(t, nextFile, []byte("tok-v2-rotated\n"))
	if err := os.Rename(nextFile, tokFile); err != nil {
		t.Fatal(err)
	}
	if got, err := ts.Token(ctx); err != nil || got != "tok-v2-rotated" {
		t.Fatalf("Token v2 = (%q, %v)", got, err)
	}

	// Invalid reload retains previous value while returning an error.
	writeFile(t, tokFile, []byte("\n"))
	if err := ts.Reload(); !errors.Is(err, secrets.ErrEmptySecret) {
		t.Fatalf("Reload(empty) err = %v, want ErrEmptySecret", err)
	}
	// Replace inode with identical byte length (and preserve mtime) to verify SameFile check.
	sameSizeA := filepath.Join(dir, "tok-same-a")
	sameSizeB := filepath.Join(dir, "tok-same-b")
	tsTime := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	writeFile(t, sameSizeA, []byte("tok-aaaa\n"))
	if err := os.Chtimes(sameSizeA, tsTime, tsTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(sameSizeA, tokFile); err != nil {
		t.Fatal(err)
	}
	if got, err := ts.Token(ctx); err != nil || got != "tok-aaaa" {
		t.Fatalf("Token sameSizeA = (%q, %v)", got, err)
	}
	writeFile(t, sameSizeB, []byte("tok-bbbb\n"))
	if err := os.Chtimes(sameSizeB, tsTime, tsTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(sameSizeB, tokFile); err != nil {
		t.Fatal(err)
	}
	if got, err := ts.Token(ctx); err != nil || got != "tok-bbbb" {
		t.Fatalf("Token sameSizeB (inode swap, identical size+mtime) = (%q, %v), want tok-bbbb", got, err)
	}
	static := secrets.NewStaticTokenSource("static-tok\r\n")
	if got, err := static.Token(ctx); err != nil || got != "static-tok" {
		t.Fatalf("static Token = (%q, %v)", got, err)
	}
}

func TestTLSReloaderAndProxyNilTransport(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")

	dir := t.TempDir()
	ca1, ca1Key, ca1PEM := generateCA(t, "ca-1")
	ca2, ca2Key, ca2PEM := generateCA(t, "ca-2")

	srvCert1, srvKey1 := issueLeaf(t, ca1, ca1Key, "server.example.test", 10, []string{"127.0.0.1", "localhost"}, x509.ExtKeyUsageServerAuth)
	cliCert1, cliKey1 := issueLeaf(t, ca1, ca1Key, "client-1", 11, nil, x509.ExtKeyUsageClientAuth)
	srvCert2, srvKey2 := issueLeaf(t, ca2, ca2Key, "server.example.test", 20, []string{"127.0.0.1", "localhost"}, x509.ExtKeyUsageServerAuth)
	cliCert2, cliKey2 := issueLeaf(t, ca2, ca2Key, "client-2", 21, nil, x509.ExtKeyUsageClientAuth)

	sCertP, sKeyP, sCAP := filepath.Join(dir, "srv.crt"), filepath.Join(dir, "srv.key"), filepath.Join(dir, "srv-ca.crt")
	cCertP, cKeyP, cCAP := filepath.Join(dir, "cli.crt"), filepath.Join(dir, "cli.key"), filepath.Join(dir, "cli-ca.crt")
	writeFile(t, sCertP, srvCert1)
	writeFile(t, sKeyP, srvKey1)
	writeFile(t, sCAP, ca1PEM)
	writeFile(t, cCertP, cliCert1)
	writeFile(t, cKeyP, cliKey1)
	writeFile(t, cCAP, ca1PEM)

	var reloadOK, reloadFail int
	srvRel, err := secrets.NewTLSReloader(secrets.TLSConfigSpec{
		CertFile: sCertP, KeyFile: sKeyP, CAFile: sCAP,
		OnReload: func(ok bool) {
			if ok {
				reloadOK++
			} else {
				reloadFail++
			}
		},
	})
	if err != nil {
		t.Fatalf("NewTLSReloader(server): %v", err)
	}
	cliRel, err := secrets.NewTLSReloader(secrets.TLSConfigSpec{CertFile: cCertP, KeyFile: cKeyP, CAFile: cCAP})
	if err != nil {
		t.Fatalf("NewTLSReloader(client): %v", err)
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(r.TLS.PeerCertificates[0].Subject.CommonName))
	}))
	srv.TLS = srvRel.ServerTLSConfig()
	srv.StartTLS()
	defer srv.Close()

	tr := cliRel.NewMTLSTransport("localhost", nil)
	if tr.Proxy != nil {
		t.Fatalf("expected Proxy == nil on mTLS transport")
	}
	// Disable keep-alives so the second request performs a fresh TLS handshake.
	tr.DisableKeepAlives = true
	cli := &http.Client{Transport: tr, Timeout: 5 * time.Second}

	resp, err := cli.Get(srv.URL)
	if err != nil {
		t.Fatalf("initial mTLS GET failed (proxy should be bypassed): %v", err)
	}
	buf := make([]byte, 64)
	n, _ := resp.Body.Read(buf)
	_ = resp.Body.Close()
	if string(buf[:n]) != "client-1" {
		t.Fatalf("initial peer CN = %q, want client-1", string(buf[:n]))
	}

	// Corrupt reload keeps previous snapshot active.
	writeFile(t, sCAP, []byte("not-a-pem"))
	if err := srvRel.Reload(); !errors.Is(err, secrets.ErrInvalidTLS) {
		t.Fatalf("bad reload err = %v, want ErrInvalidTLS", err)
	}
	if reloadFail != 1 {
		t.Fatalf("reloadFail = %d, want 1", reloadFail)
	}

	// Rotate both server and client to CA 2 live without restarting srv.
	writeFile(t, sCertP, srvCert2)
	writeFile(t, sKeyP, srvKey2)
	writeFile(t, sCAP, ca2PEM)
	writeFile(t, cCertP, cliCert2)
	writeFile(t, cKeyP, cliKey2)
	writeFile(t, cCAP, ca2PEM)
	if err := srvRel.Reload(); err != nil {
		t.Fatalf("srvRel.Reload: %v", err)
	}
	if err := cliRel.Reload(); err != nil {
		t.Fatalf("cliRel.Reload: %v", err)
	}
	if reloadOK != 1 {
		t.Fatalf("reloadOK = %d, want 1", reloadOK)
	}

	resp2, err := cli.Get(srv.URL)
	if err != nil {
		t.Fatalf("rotated mTLS GET failed: %v", err)
	}
	n2, _ := resp2.Body.Read(buf)
	_ = resp2.Body.Close()
	if string(buf[:n2]) != "client-2" {
		t.Fatalf("rotated peer CN = %q, want client-2", string(buf[:n2]))
	}
	_ = tls.VersionTLS13

	// Stalled TLS handshake must honor TLSHandshakeTimeout even without http.Client.Timeout.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, aErr := ln.Accept()
		if aErr == nil {
			accepted <- conn
		}
	}()
	stallTr := cliRel.NewMTLSTransport("localhost", &http.Transport{TLSHandshakeTimeout: 100 * time.Millisecond})
	stallCli := &http.Client{Transport: stallTr}
	start := time.Now()
	_, stallErr := stallCli.Get("https://" + ln.Addr().String())
	elapsed := time.Since(start)
	select {
	case conn := <-accepted:
		_ = conn.Close()
	default:
	}
	if stallErr == nil || !errors.Is(stallErr, context.DeadlineExceeded) {
		t.Fatalf("stalled TLS handshake err = %v, want DeadlineExceeded", stallErr)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("stalled TLS handshake took %s, expected prompt timeout", elapsed)
	}
}
