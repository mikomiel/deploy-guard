// Package secrets provides symlink-safe secret file loading, systemd
// CREDENTIALS_DIRECTORY lookups, live-reloadable file-backed tokens, and
// live-reloadable mTLS configs with proxy-isolated transports.
package secrets

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

const (
	// MaxSecretBytes caps single secret or certificate file reads.
	MaxSecretBytes int64 = 64 << 10
	// MaxPEMBytes caps certificate, key, or CA bundle reads.
	MaxPEMBytes int64 = 1 << 20
)

var (
	// ErrInvalidPath reports a relative, empty, or unsafe secret/credential path.
	ErrInvalidPath = errors.New("invalid secret path")
	// ErrNotRegularFile reports a path that does not resolve to a regular file.
	ErrNotRegularFile = errors.New("secret path is not a regular file")
	// ErrTooLarge reports a secret or PEM file exceeding size limits.
	ErrTooLarge = errors.New("secret file exceeds size limit")
	// ErrEmptySecret reports an empty secret after trimming CRLF endings.
	ErrEmptySecret = errors.New("secret value is empty")
	// ErrMissingSecret reports that no configured secret source yielded a value.
	ErrMissingSecret = errors.New("secret source is not configured")
	// ErrInvalidTLS reports invalid certificate, key, or CA bundle material.
	ErrInvalidTLS = errors.New("invalid tls material")
)

// ReadFile opens path (following symlinks such as container secret volumes or
// atomic secret-agent updates), confirms the target is a regular file via
// f.Stat, and reads at most limit bytes.
func ReadFile(path string, limit int64) ([]byte, error) {
	if path == "" || !filepath.IsAbs(path) {
		return nil, fmt.Errorf("%w: path must be absolute", ErrInvalidPath)
	}
	if limit <= 0 {
		limit = MaxSecretBytes
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %s", ErrNotRegularFile, path)
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%w: %s (>%d bytes)", ErrTooLarge, path, limit)
	}
	return data, nil
}

// ReadSecret reads a regular secret file, trims trailing CR/LF characters, and
// fails closed on empty values.
func ReadSecret(path string) (string, error) {
	data, err := ReadFile(path, MaxSecretBytes)
	if err != nil {
		return "", err
	}
	val := strings.TrimRight(string(data), "\r\n")
	if val == "" {
		return "", fmt.Errorf("%w: %s", ErrEmptySecret, path)
	}
	return val, nil
}

// LoadCredential reads a named credential from CREDENTIALS_DIRECTORY using
// symlink-safe regular-file checks.
func LoadCredential(name string) (string, error) {
	if name == "" || name == "." || strings.Contains(name, "..") ||
		strings.ContainsAny(name, `/\`) ||
		strings.IndexFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return "", fmt.Errorf("%w: invalid credential name %q", ErrInvalidPath, name)
	}
	dir := os.Getenv("CREDENTIALS_DIRECTORY")
	if dir == "" || !filepath.IsAbs(dir) {
		return "", fmt.Errorf("%w: CREDENTIALS_DIRECTORY must be an absolute path", ErrMissingSecret)
	}
	return ReadSecret(filepath.Join(dir, name))
}

// Source configures secret resolution order: File, then CREDENTIALS_DIRECTORY
// Credential, then Env.
type Source struct {
	File       string
	Credential string
	Env        string
}

// Resolve reads a secret from src without ever placing inline secrets in config.
func Resolve(src Source) (string, error) {
	if src.File != "" {
		return ReadSecret(src.File)
	}
	if src.Credential != "" && os.Getenv("CREDENTIALS_DIRECTORY") != "" {
		return LoadCredential(src.Credential)
	}
	if src.Env != "" {
		val := strings.TrimRight(os.Getenv(src.Env), "\r\n")
		if val == "" {
			return "", fmt.Errorf("%w: env %s is empty", ErrMissingSecret, src.Env)
		}
		return val, nil
	}
	return "", ErrMissingSecret
}

// TokenSource returns a live token backed by a static value or a reloadable
// regular file. On reload failure it retains the last valid value.
type TokenSource struct {
	file string

	mu      sync.RWMutex
	value   string
	info    os.FileInfo
	modTime time.Time
	size    int64
}

// NewStaticTokenSource wraps an in-memory token value.
func NewStaticTokenSource(value string) *TokenSource {
	return &TokenSource{value: strings.TrimRight(value, "\r\n")}
}

// NewFileTokenSource loads path immediately and refreshes when Reload is called
// or when file metadata changes.
func NewFileTokenSource(path string) (*TokenSource, error) {
	ts := &TokenSource{file: path}
	if err := ts.Reload(); err != nil {
		return nil, err
	}
	return ts, nil
}

func readSecretWithInfo(path string) (string, os.FileInfo, error) {
	if path == "" || !filepath.IsAbs(path) {
		return "", nil, fmt.Errorf("%w: path must be absolute", ErrInvalidPath)
	}
	f, err := os.Open(path)
	if err != nil {
		return "", nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", nil, fmt.Errorf("stat %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return "", nil, fmt.Errorf("%w: %s", ErrNotRegularFile, path)
	}
	data, err := io.ReadAll(io.LimitReader(f, MaxSecretBytes+1))
	if err != nil {
		return "", nil, fmt.Errorf("read %s: %w", path, err)
	}
	if int64(len(data)) > MaxSecretBytes {
		return "", nil, fmt.Errorf("%w: %s (>%d bytes)", ErrTooLarge, path, MaxSecretBytes)
	}
	val := strings.TrimRight(string(data), "\r\n")
	if val == "" {
		return "", nil, fmt.Errorf("%w: %s", ErrEmptySecret, path)
	}
	return val, info, nil
}

// Reload re-reads the backing file and swaps the cached value only after
// confirming the file generation did not rotate during the read. On error, the
// previous valid cached token is retained.
func (t *TokenSource) Reload() error {
	if t.file == "" {
		return nil
	}
	const maxAttempts = 4
	for range maxAttempts {
		val, openInfo, err := readSecretWithInfo(t.file)
		if err != nil {
			return err
		}
		pathInfo, err := os.Stat(t.file)
		if err != nil {
			return fmt.Errorf("stat %s: %w", t.file, err)
		}
		if !os.SameFile(openInfo, pathInfo) || !pathInfo.ModTime().Equal(openInfo.ModTime()) || pathInfo.Size() != openInfo.Size() {
			continue
		}
		t.mu.Lock()
		t.value = val
		t.info = openInfo
		t.modTime = openInfo.ModTime()
		t.size = openInfo.Size()
		t.mu.Unlock()
		return nil
	}
	return fmt.Errorf("reload %s: file rotated concurrently", t.file)
}

// Token returns the current token, automatically reloading if the backing file
// identity or metadata changed since the last read. If refresh fails, the error
// is returned without overwriting the last valid cached token.
func (t *TokenSource) Token(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if t.file == "" {
		t.mu.RLock()
		val := t.value
		t.mu.RUnlock()
		return val, nil
	}
	info, err := os.Stat(t.file)
	if err != nil {
		return "", fmt.Errorf("stat %s: %w", t.file, err)
	}
	t.mu.RLock()
	unchanged := t.info != nil && os.SameFile(info, t.info) && info.ModTime().Equal(t.modTime) && info.Size() == t.size && t.value != ""
	val := t.value
	t.mu.RUnlock()
	if unchanged {
		return val, nil
	}
	if err := t.Reload(); err != nil {
		return "", err
	}
	t.mu.RLock()
	val = t.value
	t.mu.RUnlock()
	return val, nil
}

// TLSConfigSpec configures a live-reloadable mTLS certificate, key, and CA pool.
type TLSConfigSpec struct {
	CertFile string
	KeyFile  string
	CAFile   string
	OnReload func(ok bool)
}

type tlsSnapshot struct {
	cert   tls.Certificate
	caPool *x509.CertPool
}

// TLSReloader atomically reloads mTLS cert, key, and CA material without
// interrupting active listeners or clients.
type TLSReloader struct {
	certFile string
	keyFile  string
	caFile   string
	onReload func(bool)
	snap     atomic.Pointer[tlsSnapshot]
}

// NewTLSReloader validates spec, performs the initial load synchronously, and
// returns a live TLSReloader.
func NewTLSReloader(spec TLSConfigSpec) (*TLSReloader, error) {
	r := &TLSReloader{
		certFile: spec.CertFile,
		keyFile:  spec.KeyFile,
		caFile:   spec.CAFile,
		onReload: spec.OnReload,
	}
	snap, err := r.load()
	if err != nil {
		return nil, err
	}
	r.snap.Store(snap)
	return r, nil
}

func (r *TLSReloader) load() (*tlsSnapshot, error) {
	certPEM, err := ReadFile(r.certFile, MaxPEMBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: cert: %w", ErrInvalidTLS, err)
	}
	keyPEM, err := ReadFile(r.keyFile, MaxPEMBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: key: %w", ErrInvalidTLS, err)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("%w: key pair: %v", ErrInvalidTLS, err)
	}
	caPEM, err := ReadFile(r.caFile, MaxPEMBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: ca: %w", ErrInvalidTLS, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("%w: ca bundle contains no PEM certificates", ErrInvalidTLS)
	}
	return &tlsSnapshot{cert: cert, caPool: pool}, nil
}

// Reload parses fresh certificate, key, and CA files and swaps them atomically.
// On error, the previous snapshot remains active and OnReload(false) runs.
func (r *TLSReloader) Reload() error {
	snap, err := r.load()
	if err != nil {
		if r.onReload != nil {
			r.onReload(false)
		}
		return err
	}
	r.snap.Store(snap)
	if r.onReload != nil {
		r.onReload(true)
	}
	return nil
}

// ServerTLSConfig returns a TLS 1.3 mutual-TLS server config whose certificate,
// key, and client CA pool reflect the latest Reload for every new handshake.
func (r *TLSReloader) ServerTLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		ClientAuth: tls.RequireAndVerifyClientCert,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			snap := r.snap.Load()
			if snap == nil {
				return nil, ErrInvalidTLS
			}
			return &tls.Config{
				MinVersion:   tls.VersionTLS13,
				ClientAuth:   tls.RequireAndVerifyClientCert,
				Certificates: []tls.Certificate{snap.cert},
				ClientCAs:    snap.caPool,
			}, nil
		},
	}
}

// ClientTLSConfig returns a TLS 1.3 mutual-TLS client config reflecting the
// latest Reload snapshot.
func (r *TLSReloader) ClientTLSConfig(serverName string) *tls.Config {
	snap := r.snap.Load()
	if snap == nil {
		return &tls.Config{MinVersion: tls.VersionTLS13, ServerName: serverName}
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		ServerName:   serverName,
		Certificates: []tls.Certificate{snap.cert},
		RootCAs:      snap.caPool,
	}
}

// NewMTLSTransport builds an HTTP transport that always sets Proxy: nil so an
// inherited HTTPS_PROXY cannot break internal mTLS handshakes, and dials every
// new TLS connection using the latest reloaded certificate, key, and CA pool.
func (r *TLSReloader) NewMTLSTransport(serverName string, base *http.Transport) *http.Transport {
	var tr *http.Transport
	if base != nil {
		tr = base.Clone()
	} else {
		tr = &http.Transport{
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          16,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
		}
	}
	tr.Proxy = nil
	tr.TLSClientConfig = r.ClientTLSConfig(serverName)
	hsTimeout := tr.TLSHandshakeTimeout
	if hsTimeout <= 0 {
		hsTimeout = 10 * time.Second
	}
	netDialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := netDialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		tlsConn := tls.Client(conn, r.ClientTLSConfig(serverName))
		hsCtx, cancel := context.WithTimeout(ctx, hsTimeout)
		defer cancel()
		if err := tlsConn.HandshakeContext(hsCtx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		return tlsConn, nil
	}
	return tr
}
