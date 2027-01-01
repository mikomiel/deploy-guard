package metrics_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/mikomiel/deploy-guard/internal/daemon"
	"github.com/mikomiel/deploy-guard/internal/metrics"
	"github.com/mikomiel/deploy-guard/internal/store"
)

func TestWritePrometheusSuccessAndEscaping(t *testing.T) {
	col := metrics.New()
	col.RecordEvent(daemon.Event{Kind: "completed"})
	col.RecordEvent(daemon.Event{Kind: "claimed"})
	col.RecordEvent(daemon.Event{Kind: "completed"})
	col.RecordHTTPRequest(`/v1/"delivery"\line`+"\nnext", http.MethodGet, http.StatusOK)
	col.RecordHTTPRequest("/v1/status", http.MethodGet, http.StatusOK)
	col.RecordMTLSReload(true)
	col.RecordMTLSReload(false)

	var buf bytes.Buffer
	err := col.WritePrometheus(context.Background(), &buf, func(context.Context) (daemon.StatusSnapshot, error) {
		return daemon.StatusSnapshot{
			Healthy:        true,
			NeedsReconcile: false,
			QueueDepth:     3,
			RunningCount:   1,
			UncertainCount: 2,
			Reservations:   make([]store.Reservation, 4),
		}, nil
	})
	if err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()
	wantLines := []string{
		"# HELP deploy_guard_up Whether the metrics endpoint is responding.",
		"# TYPE deploy_guard_up gauge",
		"deploy_guard_up 1",
		"deploy_guard_scrape_error 0",
		"deploy_guard_coordinator_healthy 1",
		"deploy_guard_coordinator_needs_reconcile 0",
		"deploy_guard_queue_depth 3",
		`deploy_guard_requests_active{state="running"} 1`,
		`deploy_guard_requests_active{state="uncertain"} 2`,
		"deploy_guard_reservations_held 4",
		`deploy_guard_events_total{kind="claimed"} 1`,
		`deploy_guard_events_total{kind="completed"} 2`,
		`deploy_guard_http_requests_total{method="GET",route="/v1/\"delivery\"\\line\nnext",status="200"} 1`,
		`deploy_guard_http_requests_total{method="GET",route="/v1/status",status="200"} 1`,
		`deploy_guard_mtls_reloads_total{result="error"} 1`,
		`deploy_guard_mtls_reloads_total{result="ok"} 1`,
	}
	for _, want := range wantLines {
		if !strings.Contains(out, want+"\n") {
			t.Fatalf("missing line %q in output:\n%s", want, out)
		}
	}
	if strings.Index(out, `kind="claimed"`) > strings.Index(out, `kind="completed"`) {
		t.Fatalf("expected deterministic sorted event labels:\n%s", out)
	}
}

func TestWritePrometheusScrapeErrorOmitsGauges(t *testing.T) {
	col := metrics.New()
	var buf bytes.Buffer
	err := col.WritePrometheus(context.Background(), &buf, func(context.Context) (daemon.StatusSnapshot, error) {
		return daemon.StatusSnapshot{}, errors.New("store unavailable")
	})
	if err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "deploy_guard_scrape_error 1\n") {
		t.Fatalf("expected scrape_error=1:\n%s", out)
	}
	for _, forbidden := range []string{
		"deploy_guard_coordinator_healthy",
		"deploy_guard_queue_depth",
		"deploy_guard_requests_active",
		"deploy_guard_reservations_held",
	} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("must not fabricate %s on snapshot error:\n%s", forbidden, out)
		}
	}
}

func TestHandlerMethodsAndConcurrency(t *testing.T) {
	col := metrics.New()
	h := col.Handler(func(context.Context) (daemon.StatusSnapshot, error) {
		return daemon.StatusSnapshot{Healthy: true}, nil
	})

	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if getRec.Code != http.StatusOK || getRec.Header().Get("Content-Type") != metrics.ContentType || getRec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("GET = code %d headers %v", getRec.Code, getRec.Header())
	}
	if getRec.Body.Len() == 0 {
		t.Fatalf("expected non-empty GET body")
	}

	headRec := httptest.NewRecorder()
	h.ServeHTTP(headRec, httptest.NewRequest(http.MethodHead, "/metrics", nil))
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 || headRec.Header().Get("Content-Length") == "" {
		t.Fatalf("HEAD = code %d body %d headers %v", headRec.Code, headRec.Body.Len(), headRec.Header())
	}

	postRec := httptest.NewRecorder()
	h.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if postRec.Code != http.StatusMethodNotAllowed || postRec.Header().Get("Allow") != "GET, HEAD" {
		t.Fatalf("POST = code %d headers %v", postRec.Code, postRec.Header())
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for range 50 {
				col.RecordEvent(daemon.Event{Kind: daemon.EventClaimed})
				col.RecordHTTPRequest("/metrics", http.MethodGet, http.StatusOK)
				col.RecordMTLSReload(true)
			}
		}()
		go func() {
			defer wg.Done()
			for range 20 {
				var b bytes.Buffer
				if err := col.WritePrometheus(context.Background(), &b, nil); err != nil {
					t.Errorf("concurrent WritePrometheus: %v", err)
				}
			}
		}()
	}
	wg.Wait()
}
