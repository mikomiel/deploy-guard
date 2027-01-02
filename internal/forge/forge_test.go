package forge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

const (
	shaA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	shaB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	shaC = "cccccccccccccccccccccccccccccccccccccccc"
	vp   = contract.VerdictPass
	vf   = contract.VerdictFail
	vn   = contract.VerdictNotRun
	vu   = contract.VerdictUnavailable
)

func cfg(u string) Config {
	return Config{BaseURL: u, Owner: "org", Repo: "repo", Token: "tok", PageLimit: 2, MaxPages: 3}
}
func wri(w http.ResponseWriter, c int, b string) { w.WriteHeader(c); _, _ = io.WriteString(w, b) }
func sj(s string, n int, x ...string) string {
	return fmt.Sprintf(`{"state":%q,"total_count":%d,"statuses":[%s]}`, s, n, strings.Join(x, ","))
}
func cj(n int, x ...string) string {
	return fmt.Sprintf(`{"total_count":%d,"check_runs":[%s]}`, n, strings.Join(x, ","))
}
func si(c, s string) string { return fmt.Sprintf(`{"context":%q,"state":%q}`, c, s) }
func fi(c, s string) string { return fmt.Sprintf(`{"context":%q,"status":%q}`, c, s) }
func ci(id int, n, s, c string) string {
	return fmt.Sprintf(`{"id":%d,"name":%q,"status":%q,"conclusion":%q}`, id, n, s, c)
}
func ok(id int, n, c string) string { return ci(id, n, "completed", c) }
func eq(t *testing.T, msg string, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("%s: got %v want %v", msg, got, want)
	}
}

func TestConfig(t *testing.T) {
	_, err := NewForgejoClient(Config{Owner: "o", Repo: "r"})
	eq(t, "fj", err, ErrInvalidConfig)
	for _, c := range []Config{
		{BaseURL: "ftp://example.test", Owner: "o", Repo: "r"},
		{BaseURL: "https://example.test?q=1", Owner: "o", Repo: "r"},
		{BaseURL: "https://example.test", Owner: "a/b", Repo: "r"},
		{BaseURL: "https://example.test", Owner: "..", Repo: "r"},
		{BaseURL: "https://example.test", Owner: "o", Repo: "r#x"},
		{BaseURL: "https://example.test", Owner: "o\n", Repo: "r"},
		{BaseURL: "https://example.test", Owner: "o", Repo: "r", MaxPages: -1},
	} {
		_, err := NewGitHubClient(c)
		eq(t, "cfg", err, ErrInvalidConfig)
	}
	if gh, err := NewGitHubClient(Config{Owner: "o", Repo: "r"}); err != nil || gh.baseURL != githubDefaultBaseURL {
		t.Fatal(err)
	}
}

func TestBranchAndCommits(t *testing.T) {
	p1 := fmt.Sprintf(`[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T05:04:05+02:00"}},"parents":[{"sha":"%s"}]},{"sha":"%s","commit":{"committer":{"date":"2026-01-02T02:00:00Z"}},"parents":[{"sha":"%s"}]}]`, shaA, shaB, shaB, shaC)
	p2 := fmt.Sprintf(`[{"sha":"%s","commit":{"committer":{"date":"2026-01-01T00:00:00Z"}},"parents":[]}]`, shaC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error(r.Method)
		}
		q := r.URL.Query()
		switch r.URL.EscapedPath() {
		case "/api/v1/repos/org/repo/branches/main":
			if r.Header.Get("Authorization") != "token tok" {
				t.Error("fj")
			}
			wri(w, 200, `{"commit":{"id":"`+shaA+`"},"protected":true,"enable_status_check":true,"status_check_contexts":["lint","build"]}`)
		case "/api/v1/repos/org/repo/branches/rel%2Fv1":
			wri(w, 200, `{"commit":{"id":"`+shaB+`"},"protected":false,"status_check_contexts":null}`)
		case "/api/v1/repos/org/repo/branches/chkoff":
			wri(w, 200, `{"commit":{"id":"`+shaA+`"},"protected":true,"enable_status_check":false,"status_check_contexts":["build"]}`)
		case "/api/v1/repos/org/repo/branches/unpctx":
			wri(w, 200, `{"commit":{"id":"`+shaB+`"},"protected":false,"status_check_contexts":["build"]}`)
		case "/api/v1/repos/org/repo/branches/noprot":
			wri(w, 200, `{"commit":{"id":"`+shaA+`"}}`)
		case "/api/v1/repos/org/repo/branches/noesc":
			wri(w, 200, `{"commit":{"id":"`+shaA+`"},"protected":true,"status_check_contexts":["b"]}`)
		case "/api/v1/repos/org/repo/branches/noctx":
			wri(w, 200, `{"commit":{"id":"`+shaA+`"},"protected":true,"enable_status_check":true}`)
		case "/repos/org/repo/branches/main":
			if r.Header.Get("Authorization") != "Bearer tok" || r.Header.Get("Accept") != "application/vnd.github+json" || r.Header.Get("X-GitHub-Api-Version") != "2022-11-28" {
				t.Error("gh")
			}
			wri(w, 200, `{"commit":{"sha":"`+shaA+`"},"protected":true,"protection":{"required_status_checks":{"contexts":["vet","build"]}}}`)
		case "/repos/org/repo/branches/en":
			wri(w, 200, `{"commit":{"sha":"`+shaA+`"},"protected":true,"protection":{"enabled":true,"required_status_checks":{"contexts":["vet","build"]}}}`)
		case "/repos/org/repo/branches/dev":
			wri(w, 200, `{"commit":{"sha":"`+shaB+`"},"protected":false,"protection":null}`)
		case "/repos/org/repo/branches/noprot":
			wri(w, 200, `{"commit":{"sha":"`+shaA+`"}}`)
		case "/repos/org/repo/branches/noobj":
			wri(w, 200, `{"commit":{"sha":"`+shaA+`"},"protected":true}`)
		case "/repos/org/repo/branches/disen":
			wri(w, 200, `{"commit":{"sha":"`+shaA+`"},"protected":true,"protection":{"enabled":false,"required_status_checks":{"contexts":["build"]}}}`)
		case "/repos/org/repo/branches/noctx":
			wri(w, 200, `{"commit":{"sha":"`+shaA+`"},"protected":true,"protection":{"required_status_checks":{}}}`)
		case "/api/v1/repos/org/repo/commits", "/repos/org/repo/commits":
			if strings.HasPrefix(r.URL.Path, "/api/v1/") && (q.Get("stat") != "false" || q.Get("verification") != "false" || q.Get("files") != "false") {
				t.Error("flags")
			}
			if q.Get("sha") == "loop" {
				wri(w, 200, fmt.Sprintf(`[{"sha":"%040x","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]},{"sha":"%040x","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]}]`, 1, 2))
			} else if q.Get("sha") == fmt.Sprintf("%040x", 1) {
				p := 2
				if q.Get("page") == "3" {
					p = 3
				}
				wri(w, 200, fmt.Sprintf(`[{"sha":"%040x","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]},{"sha":"%040x","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]}]`, p*2-1, p*2))
			} else if q.Get("page") == "1" {
				wri(w, 200, p1)
			} else {
				wri(w, 200, p2)
			}
		default:
			wri(w, 200, `{"commit":{"sha":"BAD"}}`)
		}
	}))
	t.Cleanup(srv.Close)
	bg, ts := context.Background(), time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	fj, _ := NewForgejoClient(cfg(srv.URL + "/"))
	gh, _ := NewGitHubClient(cfg(srv.URL))
	for _, tc := range []struct {
		c         Client
		req2, unp string
	}{{fj, "lint", "rel/v1"}, {gh, "vet", "dev"}} {
		bh, err := tc.c.BranchHead(bg, "main")
		if err != nil || bh.SHA != shaA || !bh.Protected || !slices.Equal(bh.RequiredChecks, []string{"build", tc.req2}) {
			t.Fatalf("main: %+v %v", bh, err)
		}
		if u, err := tc.c.BranchHead(bg, tc.unp); err != nil || u.Protected || u.RequiredChecks == nil || len(u.RequiredChecks) != 0 {
			t.Fatalf("unp: %+v %v", u, err)
		}
		_, err = tc.c.BranchHead(bg, "../x")
		eq(t, "traversal", err, ErrInvalidRef)
		cs, err := tc.c.Commits(bg, shaA, 3)
		if err != nil || len(cs) != 3 || !cs[0].CommittedAt.Equal(ts) || cs[0].CommittedAt.Location() != time.UTC || cs[2].ParentSHAs == nil || len(cs[2].ParentSHAs) != 0 {
			t.Fatalf("commits: %+v %v", cs, err)
		}
		if lim, err := tc.c.Commits(bg, "main", 0); err != nil || len(lim) != 2 {
			t.Fatalf("limit: %d %v", len(lim), err)
		}
		_, err = tc.c.Commits(bg, shaB, 2)
		eq(t, "head", err, ErrBadSchema)
		_, err = tc.c.Commits(bg, "loop", 10)
		eq(t, "maxPages", err, ErrBadSchema)
	}
	if bh, err := fj.BranchHead(bg, "chkoff"); err != nil || bh.SHA != shaA || !bh.Protected || bh.RequiredChecks == nil || len(bh.RequiredChecks) != 0 {
		t.Fatalf("fj chkoff: %+v %v", bh, err)
	}
	if bh, err := fj.BranchHead(bg, "unpctx"); err != nil || bh.SHA != shaB || bh.Protected || bh.RequiredChecks == nil || len(bh.RequiredChecks) != 0 {
		t.Fatalf("fj unpctx: %+v %v", bh, err)
	}
	if bh, err := gh.BranchHead(bg, "en"); err != nil || bh.SHA != shaA || !bh.Protected || !slices.Equal(bh.RequiredChecks, []string{"build", "vet"}) {
		t.Fatalf("gh en: %+v %v", bh, err)
	}
	for _, b := range []string{"noprot", "noesc", "noctx"} {
		_, err := fj.BranchHead(bg, b)
		eq(t, "fj "+b, err, ErrBadSchema)
	}
	for _, b := range []string{"bad", "noprot", "noobj", "disen", "noctx"} {
		_, err := gh.BranchHead(bg, b)
		eq(t, "gh "+b, err, ErrBadSchema)
	}
}

func TestCheckVerdict(t *testing.T) {
	var fn func(p string, cr bool) string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wri(w, 200, fn(r.URL.Query().Get("page"), strings.HasSuffix(r.URL.Path, "/check-runs")))
	}))
	t.Cleanup(srv.Close)
	bg := context.Background()
	fj, _ := NewForgejoClient(cfg(srv.URL))
	gh, _ := NewGitHubClient(cfg(srv.URL))
	type rfn func(string, bool) string
	pg := func(p, a, b string) string {
		if p == "1" {
			return a
		}
		return b
	}
	pf := func(a, b string) rfn {
		return func(p string, _ bool) string { return pg(p, a, b) }
	}
	st := func(s, r string) rfn {
		return func(_ string, cr bool) string {
			if !cr {
				return s
			}
			return r
		}
	}
	for i, tc := range []struct {
		c   Client
		ref string
		v   contract.Verdict
		run bool
		n   int
		err error
		fn  rfn
	}{
		{fj, "main", "", false, 0, ErrInvalidRef, nil},
		{gh, strings.ToUpper(shaA), "", false, 0, ErrInvalidRef, nil},
		{fj, shaA, vp, false, 3, nil, pf(sj("success", 3, fi("v", "success"), fi("b", "success")), sj("success", 3, fi("t", "success")))},
		{fj, shaA, vn, true, 2, nil, st(sj("pending", 2, fi("a", "success"), fi("b", "pending")), "")},
		{fj, shaA, vf, true, 2, nil, st(sj("failure", 2, fi("a", "failure"), fi("b", "pending")), "")},
		{fj, shaA, vf, false, 1, nil, st(sj("warning", 1, fi("s", "warning")), "")},
		{fj, shaA, vn, false, 0, nil, st(sj("", 0), "")},
		{fj, shaA, "", false, 0, ErrBadSchema, st(sj("success", 1, si("a", "success")), "")},
		{fj, shaA, "", false, 0, ErrBadSchema, st(sj("failure", 1, fi("a", "success")), "")},
		{fj, shaA, "", false, 0, ErrBadSchema, st(sj("success", 0), "")},
		{fj, shaA, "", false, 0, ErrBadSchema, st(sj("failure", 0), "")},
		{fj, shaA, "", false, 0, ErrBadSchema, pf(sj("success", 3, fi("a", "success"), fi("b", "success")), sj("failure", 3, fi("c", "failure")))},
		{fj, shaA, "", false, 0, ErrBadSchema, st(sj("success", 3, fi("a", "success")), "")},
		{fj, shaA, "", false, 0, ErrBadSchema, st(sj("mystery", 1, fi("a", "mystery")), "")},
		{gh, shaA, vp, false, 3, nil, func(p string, cr bool) string {
			if !cr {
				return sj("success", 1, si("l", "success"))
			}
			return pg(p, cj(3, ok(10, "ci", "failure"), ok(11, "o", "skipped")), cj(3, ok(20, "ci", "neutral")))
		}},
		{gh, shaA, vf, true, 2, nil, st(sj("pending", 1, si("s", "pending")), cj(1, ok(5, "ci", "timed_out")))},
		{gh, shaA, vn, true, 1, nil, st(sj("pending", 0), cj(1, ci(5, "ci", "in_progress", "")))},
		{gh, shaA, vn, false, 0, nil, st(sj("pending", 0), cj(0))},
		{gh, shaA, "", false, 0, ErrBadSchema, st(sj("success", 1, fi("a", "success")), "")},
		{gh, shaA, "", false, 0, ErrBadSchema, st(sj("failure", 1, si("a", "success")), "")},
		{gh, shaA, "", false, 0, ErrBadSchema, st(sj("failure", 0), cj(0))},
		{gh, shaA, "", false, 0, ErrBadSchema, func(p string, cr bool) string {
			if !cr {
				return sj("pending", 0)
			}
			return pg(p, cj(3, ok(1, "a", "success"), ok(2, "b", "success")), cj(4, ok(3, "c", "success")))
		}},
		{gh, shaA, "", false, 0, ErrBadSchema, st(sj("warning", 1, si("a", "warning")), "")},
		{gh, shaA, "", false, 0, ErrBadSchema, st(sj("pending", 0), cj(1, ok(1, "a", "weird")))},
	} {
		fn = tc.fn
		sum, err := tc.c.CheckVerdict(bg, tc.ref)
		eq(t, fmt.Sprint(i), err, tc.err)
		if tc.err == nil && (sum.Verdict != tc.v || sum.Running != tc.run || sum.Checks == nil || len(sum.Checks) != tc.n) {
			t.Fatalf("%d: %+v", i, sum)
		}
	}
}

func TestSecurityAndErrors(t *testing.T) {
	var hit bool
	target := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		hit = true
		if r.Header.Get("Authorization") != "" {
			t.Errorf("auth leaked")
		}
	}))
	t.Cleanup(target.Close)
	var code int
	var hdrs map[string]string
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for k, v := range hdrs {
			w.Header().Set(k, v)
		}
		wri(w, code, body)
	}))
	t.Cleanup(srv.Close)
	bg, caller, c0 := context.Background(), &http.Client{}, cfg(srv.URL)
	c0.HTTPClient, c0.MaxResponseBytes = caller, 32
	c, err := NewForgejoClient(c0)
	if err != nil || caller.Timeout != 0 || caller.CheckRedirect != nil {
		t.Fatal("caller", err)
	}
	code, hdrs, body = 302, map[string]string{"Location": target.URL}, ""
	_, err = c.BranchHead(bg, "main")
	if !errors.Is(err, ErrRedirectRefused) || hit {
		t.Fatal("redir", err, hit)
	}
	code, hdrs, body = 200, nil, `{"x":"`+strings.Repeat("a", 64)+`"}`
	_, err = c.BranchHead(bg, "main")
	eq(t, "size", err, ErrResponseTooLarge)
	for _, tc := range []struct {
		c int
		h map[string]string
		w error
	}{
		{401, nil, ErrUnauthorized},
		{403, nil, ErrUnauthorized},
		{403, map[string]string{"X-RateLimit-Remaining": "0"}, ErrUnavailable},
		{403, map[string]string{"Retry-After": "10"}, ErrUnavailable},
		{404, nil, ErrNotFound},
		{429, nil, ErrUnavailable},
		{503, nil, ErrUnavailable},
	} {
		code, hdrs, body = tc.c, tc.h, ""
		_, err = c.BranchHead(bg, "main")
		eq(t, fmt.Sprint(tc.c), err, tc.w)
	}
	ctx, cancel := context.WithCancel(bg)
	cancel()
	_, err = c.BranchHead(ctx, "main")
	eq(t, "cancel", err, context.Canceled)
	if s := aggregateVerdict(shaA, []CheckContext{{"b", vu, false}, {"a", vf, false}}); s.Verdict != vf || s.Checks[0].Name != "a" {
		t.Fatalf("fail>unavail: %+v", s)
	}
	if s := aggregateVerdict(shaA, []CheckContext{{"a", vp, false}, {"b", vu, false}}); s.Verdict != vu {
		t.Fatalf("unavail>pass: %+v", s)
	}
}

func TestCommitsAnchorAndOverlap(t *testing.T) {
	cobj := func(s string) string {
		return fmt.Sprintf(`{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]}`, s)
	}
	var page2SHA string
	var overlap bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("page") == "1" {
			if overlap {
				wri(w, 200, "["+cobj(shaC)+","+cobj(shaB)+"]")
				return
			}
			wri(w, 200, "["+cobj(shaA)+","+cobj(shaB)+"]")
			return
		}
		page2SHA = q.Get("sha")
		if overlap {
			wri(w, 200, "["+cobj(shaB)+","+cobj(shaA)+"]")
			return
		}
		wri(w, 200, "["+cobj(shaC)+"]")
	}))
	t.Cleanup(srv.Close)
	bg := context.Background()
	gh, _ := NewGitHubClient(cfg(srv.URL))
	cs, err := gh.Commits(bg, "main", 3)
	if err != nil || page2SHA != shaA || len(cs) != 3 || cs[0].SHA != shaA || cs[2].SHA != shaC {
		t.Fatalf("anchor: sha=%q cs=%+v err=%v", page2SHA, cs, err)
	}
	overlap = true
	_, err = gh.Commits(bg, "main", 3)
	eq(t, "overlap", err, ErrBadSchema)
}

func TestCheckRunsDriftAndDupID(t *testing.T) {
	var calls int
	var dup bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/check-runs") {
			wri(w, 200, sj("pending", 0))
			return
		}
		calls++
		if dup {
			wri(w, 200, cj(2, ok(1, "a", "success"), ok(1, "a", "success")))
			return
		}
		switch calls {
		case 1:
			wri(w, 200, cj(2, ok(1, "a", "success")))
		case 2, 4:
			wri(w, 200, cj(2, ok(2, "b", "success")))
		case 3:
			wri(w, 200, cj(2, ci(1, "a", "in_progress", "")))
		default:
			t.Errorf("unexpected check-runs call %d", calls)
			wri(w, 500, "")
		}
	}))
	t.Cleanup(srv.Close)
	bg := context.Background()
	c := cfg(srv.URL)
	c.PageLimit = 1
	gh, _ := NewGitHubClient(c)
	sum, err := gh.CheckVerdict(bg, shaA)
	if !errors.Is(err, ErrUnavailable) || sum.Verdict == vp || calls != 4 {
		t.Fatalf("drift: calls=%d sum=%+v err=%v", calls, sum, err)
	}
	dup = true
	c.PageLimit = 2
	gh2, _ := NewGitHubClient(c)
	_, err = gh2.CheckVerdict(bg, shaA)
	eq(t, "dup id", err, ErrBadSchema)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTransportErrorScrubsProxyUserinfoAndUsesTokenFunc(t *testing.T) {
	var seenAuth string
	c := cfg("https://api.example.test")
	c.TokenFunc = func(context.Context) (string, error) { return "dyn-tok-1", nil }
	c.HTTPClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			seenAuth = r.Header.Get("Authorization")
			return nil, errors.New(`proxyconnect tcp: dial http://proxyuser:p@ssword@proxy.example.test:8080: refused`)
		}),
	}
	gh, err := NewGitHubClient(c)
	if err != nil {
		t.Fatal(err)
	}
	_, err = gh.BranchHead(context.Background(), "main")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
	if seenAuth != "Bearer dyn-tok-1" {
		t.Fatalf("Authorization = %q, want Bearer dyn-tok-1", seenAuth)
	}
	msg := err.Error()
	if strings.Contains(msg, "proxyuser") || strings.Contains(msg, "p@ssword") {
		t.Fatalf("error leaked proxy credentials: %s", msg)
	}
	if !strings.Contains(msg, "http://[REDACTED]@proxy.example.test:8080") {
		t.Fatalf("error missing redacted proxy URL: %s", msg)
	}

	c.TokenFunc = func(context.Context) (string, error) {
		return "", errors.New("load https://user:secret@vault.example.test/tok failed")
	}
	gh2, err := NewGitHubClient(c)
	if err != nil {
		t.Fatal(err)
	}
	_, err = gh2.BranchHead(context.Background(), "main")
	if !errors.Is(err, ErrUnavailable) || strings.Contains(err.Error(), "secret") || !strings.Contains(err.Error(), "https://[REDACTED]@vault.example.test/tok") {
		t.Fatalf("tokenFunc error not scrubbed cleanly: %v", err)
	}
}

func TestCompareCommits(t *testing.T) {
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/compare/"+shaA+"..."+shaB) {
			http.NotFound(w, r)
			return
		}
		wri(w, 200, body)
	}))
	defer srv.Close()

	c, err := NewGitHubClient(Config{BaseURL: srv.URL, Owner: "org", Repo: "app"})
	if err != nil {
		t.Fatal(err)
	}
	body = fmt.Sprintf(`{"total_commits":1,"commits":[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[{"sha":"%s"}]}]}`, shaB, shaA)
	got, err := c.CompareCommits(context.Background(), shaA, shaB)
	if err != nil || len(got) != 1 || got[0].SHA != shaB {
		t.Fatalf("CompareCommits = (%+v, %v), want [%s]", got, err, shaB)
	}
	// Truncated total_commits must fail closed.
	body = fmt.Sprintf(`{"total_commits":2,"commits":[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]}]}`, shaB)
	if _, err := c.CompareCommits(context.Background(), shaA, shaB); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("truncated CompareCommits err = %v, want ErrUnavailable", err)
	}
	// Missing commits array, missing total_commits, or missing requested head fails closed.
	body = `{"total_commits":0}`
	if _, err := c.CompareCommits(context.Background(), shaA, shaB); !errors.Is(err, ErrBadSchema) {
		t.Fatalf("missing commits err = %v, want ErrBadSchema", err)
	}
	body = fmt.Sprintf(`{"commits":[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]}]}`, shaB)
	if _, err := c.CompareCommits(context.Background(), shaA, shaB); !errors.Is(err, ErrBadSchema) {
		t.Fatalf("missing total_commits err = %v, want ErrBadSchema", err)
	}
	body = fmt.Sprintf(`{"status":"ahead","total_commits":1,"commits":[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]}]}`, shaC)
	if _, err := c.CompareCommits(context.Background(), shaA, shaB); !errors.Is(err, ErrBadSchema) {
		t.Fatalf("missing head err = %v, want ErrBadSchema", err)
	}
	// Contradictory status/count responses fail closed.
	for _, bad := range []string{
		fmt.Sprintf(`{"status":"identical","total_commits":1,"commits":[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]}]}`, shaB),
		fmt.Sprintf(`{"status":"behind","total_commits":1,"commits":[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":[]}]}`, shaB),
		`{"status":"ahead","total_commits":0,"commits":[]}`,
		fmt.Sprintf(`{"status":"ahead","total_commits":1,"commits":[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":null}]}`, shaB),
	} {
		body = bad
		if _, err := c.CompareCommits(context.Background(), shaA, shaB); !errors.Is(err, ErrBadSchema) {
			t.Fatalf("bad compare %s err = %v, want ErrBadSchema", bad, err)
		}
	}
	body = `{"status":"ahead"}`
	if st, err := c.CompareStatus(context.Background(), shaA, shaB); err != nil || st != "ahead" {
		t.Fatalf("CompareStatus = (%q, %v), want ahead", st, err)
	}
	body = `{"status":"bogus"}`
	if _, err := c.CompareStatus(context.Background(), shaA, shaB); !errors.Is(err, ErrBadSchema) {
		t.Fatalf("bad CompareStatus err = %v, want ErrBadSchema", err)
	}
	// Status-less Forgejo response using merge_base_commit.
	body = fmt.Sprintf(`{"total_commits":1,"merge_base_commit":{"sha":"%s"}}`, shaA)
	if st, err := c.CompareStatus(context.Background(), shaA, shaB); err != nil || st != "ahead" {
		t.Fatalf("merge_base CompareStatus = (%q, %v), want ahead", st, err)
	}
	// Status-less Forgejo response without merge_base_commit uses symmetric total_commits.
	var symFwd, symRev string
	symSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/compare/"+shaA+"..."+shaB):
			wri(w, 200, symFwd)
		case strings.HasSuffix(r.URL.Path, "/compare/"+shaB+"..."+shaA):
			wri(w, 200, symRev)
		default:
			http.NotFound(w, r)
		}
	}))
	defer symSrv.Close()
	fc, err := NewForgejoClient(Config{BaseURL: symSrv.URL, Owner: "org", Repo: "app"})
	if err != nil {
		t.Fatal(err)
	}
	symFwd, symRev = `{"total_commits":3}`, `{"total_commits":0}`
	if st, err := fc.CompareStatus(context.Background(), shaA, shaB); err != nil || st != "ahead" {
		t.Fatalf("forgejo ahead = (%q, %v), want ahead", st, err)
	}
	symFwd, symRev = `{"total_commits":2}`, `{"total_commits":1}`
	if st, err := fc.CompareStatus(context.Background(), shaA, shaB); err != nil || st != "diverged" {
		t.Fatalf("forgejo diverged = (%q, %v), want diverged", st, err)
	}
}

func TestCommitsRequiresExplicitParents(t *testing.T) {
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		wri(w, 200, body)
	}))
	defer srv.Close()
	c, err := NewGitHubClient(Config{BaseURL: srv.URL, Owner: "org", Repo: "app"})
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		fmt.Sprintf(`[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}}}]`, shaA),
		fmt.Sprintf(`[{"sha":"%s","commit":{"committer":{"date":"2026-01-02T00:00:00Z"}},"parents":null}]`, shaA),
	} {
		body = bad
		if _, err := c.Commits(context.Background(), shaA, 1); !errors.Is(err, ErrBadSchema) {
			t.Fatalf("Commits %s err = %v, want ErrBadSchema", bad, err)
		}
	}
}
