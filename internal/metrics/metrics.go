// Package metrics exposes zero-dependency Prometheus v0.0.4 text exposition
// for daemon coordinator state, events, HTTP requests, and mTLS reloads.
package metrics

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/mikomiel/deploy-guard/internal/daemon"
)

// ContentType is the Prometheus v0.0.4 exposition media type.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

type httpKey struct {
	method string
	route  string
	status string
}

// Collector tracks bounded-cardinality coordinator, HTTP, and mTLS counters.
type Collector struct {
	mu          sync.Mutex
	events      map[string]uint64
	httpReqs    map[httpKey]uint64
	mtlsReloads map[string]uint64
}

// New returns an initialized Collector.
func New() *Collector {
	return &Collector{
		events:      make(map[string]uint64),
		httpReqs:    make(map[httpKey]uint64),
		mtlsReloads: make(map[string]uint64),
	}
}

// RecordEvent increments the counter for ev.Kind.
func (c *Collector) RecordEvent(ev daemon.Event) {
	kind := ev.Kind
	if kind == "" {
		kind = "unknown"
	}
	c.mu.Lock()
	c.events[kind]++
	c.mu.Unlock()
}

// RecordHTTPRequest increments the counter for a route template, HTTP method,
// and response status code.
func (c *Collector) RecordHTTPRequest(route, method string, status int) {
	key := httpKey{
		method: method,
		route:  route,
		status: strconv.Itoa(status),
	}
	c.mu.Lock()
	c.httpReqs[key]++
	c.mu.Unlock()
}

// RecordMTLSReload increments the counter for mTLS reload success or failure.
func (c *Collector) RecordMTLSReload(ok bool) {
	result := "error"
	if ok {
		result = "ok"
	}
	c.mu.Lock()
	c.mtlsReloads[result]++
	c.mu.Unlock()
}

// WritePrometheus buffers and writes Prometheus v0.0.4 metrics to w.
// When snapFn returns an error, deploy_guard_scrape_error is set to 1 and
// coordinator gauges are omitted rather than fabricated as zero.
func (c *Collector) WritePrometheus(ctx context.Context, w io.Writer, snapFn func(context.Context) (daemon.StatusSnapshot, error)) error {
	var (
		snap       daemon.StatusSnapshot
		scrapeErr  bool
		haveSnap   bool
		events     map[string]uint64
		httpReqs   map[httpKey]uint64
		mtlsReload map[string]uint64
	)
	if snapFn != nil {
		var err error
		snap, err = snapFn(ctx)
		if err != nil {
			scrapeErr = true
		} else {
			haveSnap = true
		}
	}

	c.mu.Lock()
	events = cloneMap(c.events)
	httpReqs = cloneMap(c.httpReqs)
	mtlsReload = cloneMap(c.mtlsReloads)
	c.mu.Unlock()

	var buf bytes.Buffer
	writeHeader(&buf, "deploy_guard_up", "gauge", "Whether the metrics endpoint is responding.")
	fmt.Fprintf(&buf, "deploy_guard_up 1\n")

	writeHeader(&buf, "deploy_guard_scrape_error", "gauge", "Whether reading the coordinator snapshot failed (1) or succeeded (0).")
	fmt.Fprintf(&buf, "deploy_guard_scrape_error %d\n", boolMetric(scrapeErr))

	if haveSnap {
		writeHeader(&buf, "deploy_guard_coordinator_healthy", "gauge", "Whether the coordinator is healthy (1) or unhealthy (0).")
		fmt.Fprintf(&buf, "deploy_guard_coordinator_healthy %d\n", boolMetric(snap.Healthy))

		writeHeader(&buf, "deploy_guard_coordinator_needs_reconcile", "gauge", "Whether the coordinator requires reconciliation before claiming (1) or not (0).")
		fmt.Fprintf(&buf, "deploy_guard_coordinator_needs_reconcile %d\n", boolMetric(snap.NeedsReconcile))

		writeHeader(&buf, "deploy_guard_queue_depth", "gauge", "Number of queued or waiting-approval requests.")
		fmt.Fprintf(&buf, "deploy_guard_queue_depth %d\n", snap.QueueDepth)

		writeHeader(&buf, "deploy_guard_requests_active", "gauge", "Number of active requests by state.")
		fmt.Fprintf(&buf, "deploy_guard_requests_active{state=\"running\"} %d\n", snap.RunningCount)
		fmt.Fprintf(&buf, "deploy_guard_requests_active{state=\"uncertain\"} %d\n", snap.UncertainCount)

		writeHeader(&buf, "deploy_guard_reservations_held", "gauge", "Number of currently held resource reservations.")
		fmt.Fprintf(&buf, "deploy_guard_reservations_held %d\n", len(snap.Reservations))
	}

	if len(events) > 0 {
		writeHeader(&buf, "deploy_guard_events_total", "counter", "Total coordinator events emitted by kind.")
		keys := make([]string, 0, len(events))
		for k := range events {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			fmt.Fprintf(&buf, "deploy_guard_events_total{kind=\"%s\"} %d\n", escapeLabel(k), events[k])
		}
	}

	if len(httpReqs) > 0 {
		writeHeader(&buf, "deploy_guard_http_requests_total", "counter", "Total HTTP requests handled by method, route, and status.")
		keys := make([]httpKey, 0, len(httpReqs))
		for k := range httpReqs {
			keys = append(keys, k)
		}
		slices.SortFunc(keys, func(a, b httpKey) int {
			if c := strings.Compare(a.method, b.method); c != 0 {
				return c
			}
			if c := strings.Compare(a.route, b.route); c != 0 {
				return c
			}
			return strings.Compare(a.status, b.status)
		})
		for _, k := range keys {
			fmt.Fprintf(
				&buf,
				"deploy_guard_http_requests_total{method=\"%s\",route=\"%s\",status=\"%s\"} %d\n",
				escapeLabel(k.method),
				escapeLabel(k.route),
				escapeLabel(k.status),
				httpReqs[k],
			)
		}
	}

	if len(mtlsReload) > 0 {
		writeHeader(&buf, "deploy_guard_mtls_reloads_total", "counter", "Total mTLS certificate reload attempts by result.")
		keys := make([]string, 0, len(mtlsReload))
		for k := range mtlsReload {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			fmt.Fprintf(&buf, "deploy_guard_mtls_reloads_total{result=\"%s\"} %d\n", escapeLabel(k), mtlsReload[k])
		}
	}

	_, err := w.Write(buf.Bytes())
	return err
}

// Handler returns an http.Handler serving GET and HEAD Prometheus scrapes.
func (c *Collector) Handler(snapFn func(context.Context) (daemon.StatusSnapshot, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var buf bytes.Buffer
		if err := c.WritePrometheus(r.Context(), &buf, snapFn); err != nil {
			http.Error(w, "failed to render metrics", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", ContentType)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Length", strconv.Itoa(buf.Len()))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(buf.Bytes())
		}
	})
}

func writeHeader(buf *bytes.Buffer, name, metricType, help string) {
	fmt.Fprintf(buf, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, metricType)
}

func boolMetric(v bool) int {
	if v {
		return 1
	}
	return 0
}

func escapeLabel(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		switch s[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func cloneMap[K comparable, V any](in map[K]V) map[K]V {
	if len(in) == 0 {
		return nil
	}
	out := make(map[K]V, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
