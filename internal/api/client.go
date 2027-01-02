package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/delivery"
	"github.com/mikomiel/deploy-guard/internal/secrets"
)

// ClientConfig configures the read-only mTLS CLI client.
type ClientConfig struct {
	Addr       string
	ServerName string
	CertFile   string
	KeyFile    string
	CAFile     string
	Timeout    time.Duration
}

// Client queries the read-only mutual-TLS deploy-guard API.
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient loads mTLS material and returns a Proxy-free TLS 1.3 Client.
func NewClient(cfg ClientConfig) (*Client, error) {
	addr := strings.TrimSpace(cfg.Addr)
	if addr == "" {
		return nil, fmt.Errorf("api client: addr is required")
	}
	if !strings.HasPrefix(addr, "https://") {
		addr = "https://" + addr
	}
	u, err := url.Parse(addr)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return nil, fmt.Errorf("api client: invalid https address %q", cfg.Addr)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.TrimRight(u.Path, "/") != "" {
		return nil, fmt.Errorf("api client: address %q must not include userinfo, path, query, or fragment", cfg.Addr)
	}
	reloader, err := secrets.NewTLSReloader(secrets.TLSConfigSpec{
		CertFile: cfg.CertFile,
		KeyFile:  cfg.KeyFile,
		CAFile:   cfg.CAFile,
	})
	if err != nil {
		return nil, err
	}
	serverName := cfg.ServerName
	if serverName == "" {
		serverName = u.Hostname()
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	tr := &http.Transport{
		Proxy:           nil,
		TLSClientConfig: reloader.ClientTLSConfig(serverName),
	}
	return &Client{
		baseURL: strings.TrimRight(u.String(), "/"),
		http: &http.Client{
			Transport: tr,
			Timeout:   timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// Status calls GET /v1/status and verifies required caller and list fields.
func (c *Client) Status(ctx context.Context) (StatusResponse, error) {
	var out StatusResponse
	if err := c.getJSON(ctx, PathStatus, &out); err != nil {
		return out, err
	}
	if out.Caller.Identity == "" || out.Caller.Role == "" || out.ActiveRequestIDs == nil || out.Reservations == nil {
		return out, fmt.Errorf("%s returned incomplete status payload", PathStatus)
	}
	return out, nil
}

// Queue calls GET /v1/queue and verifies both slices are present.
func (c *Client) Queue(ctx context.Context) (QueueResponse, error) {
	var out QueueResponse
	if err := c.getJSON(ctx, PathQueue, &out); err != nil {
		return out, err
	}
	if out.Queue == nil || out.Active == nil {
		return out, fmt.Errorf("%s returned incomplete queue payload", PathQueue)
	}
	return out, nil
}

// Decisions calls GET /v1/decisions and verifies the decisions slice is present.
func (c *Client) Decisions(ctx context.Context, target string, limit int) (DecisionsResponse, error) {
	q := url.Values{}
	if target != "" {
		q.Set("target", target)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	path := PathDecisions
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out DecisionsResponse
	if err := c.getJSON(ctx, path, &out); err != nil {
		return out, err
	}
	if out.Decisions == nil {
		return out, fmt.Errorf("%s returned incomplete decisions payload", PathDecisions)
	}
	return out, nil
}

// Delivery calls GET /v1/delivery and validates the delivery-status.v1 document.
func (c *Client) Delivery(ctx context.Context) (delivery.Document, error) {
	var out delivery.Document
	if err := c.getJSON(ctx, PathDelivery, &out); err != nil {
		return out, err
	}
	if err := delivery.ValidateDocument(out, time.Now().UTC()); err != nil {
		return out, fmt.Errorf("%s returned invalid document: %w", PathDelivery, err)
	}
	return out, nil
}

func (c *Client) getJSON(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read %s response: %w", path, err)
	}
	if len(body) > maxResponseBytes {
		return fmt.Errorf("%s response exceeds %d bytes", path, maxResponseBytes)
	}
	if resp.StatusCode != http.StatusOK {
		var errBody struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(body, &errBody) == nil && errBody.Error != "" {
			return fmt.Errorf("%s returned HTTP %d: %s", path, resp.StatusCode, errBody.Error)
		}
		return fmt.Errorf("%s returned HTTP %d", path, resp.StatusCode)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return nil
}
