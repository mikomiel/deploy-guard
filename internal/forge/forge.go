// Package forge provides read-only Forgejo and GitHub REST adapters.
package forge

import (
	"cmp"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

const (
	MaxResponseBytes     int64 = 2 << 20
	DefaultPageLimit           = 50
	DefaultMaxPages            = 20
	defaultHTTPTimeout         = 15 * time.Second
	githubDefaultBaseURL       = "https://api.github.com"
	githubAPIVersion           = "2022-11-28"
)

var (
	ErrInvalidConfig    = errors.New("invalid forge config")
	ErrInvalidRef       = errors.New("invalid git ref")
	ErrRedirectRefused  = errors.New("redirect refused")
	ErrResponseTooLarge = errors.New("response too large")
	ErrBadSchema        = errors.New("invalid forge response schema")
	ErrUnavailable      = errors.New("forge unavailable")
	ErrUnauthorized     = errors.New("forge unauthorized")
	ErrNotFound         = errors.New("forge resource not found")
)

type Config struct {
	BaseURL, Owner, Repo, Token string
	TokenFunc                   func(context.Context) (string, error)
	HTTPClient                  *http.Client
	PageLimit, MaxPages         int
	MaxResponseBytes            int64
}
type BranchHead struct {
	Branch, SHA    string
	Protected      bool
	RequiredChecks []string
}
type CommitInfo struct {
	SHA         string
	CommittedAt time.Time
	ParentSHAs  []string
}
type CheckContext struct {
	Name    string
	Verdict contract.Verdict
	Running bool
}
type CheckSummary struct {
	Ref     string
	Verdict contract.Verdict
	Running bool
	Checks  []CheckContext
}
type Client interface {
	BranchHead(ctx context.Context, branch string) (BranchHead, error)
	Commits(ctx context.Context, ref string, limit int) ([]CommitInfo, error)
	CheckVerdict(ctx context.Context, ref string) (CheckSummary, error)
}

type ForgejoClient struct{ httpClient }
type GitHubClient struct{ httpClient }

var (
	_ Client = (*ForgejoClient)(nil)
	_ Client = (*GitHubClient)(nil)
)

func NewForgejoClient(cfg Config) (*ForgejoClient, error) {
	hc, err := newHTTPClient(cfg, false)
	return &ForgejoClient{hc}, err
}

func NewGitHubClient(cfg Config) (*GitHubClient, error) {
	hc, err := newHTTPClient(cfg, true)
	return &GitHubClient{hc}, err
}

type httpClient struct {
	github                   bool
	baseURL, repoBase, token string
	tokenFunc                func(context.Context) (string, error)
	client                   *http.Client
	pageLimit, maxPages      int
	maxBytes                 int64
}

func newHTTPClient(cfg Config, gh bool) (httpClient, error) {
	base := strings.TrimSpace(cfg.BaseURL)
	if base == "" && gh {
		base = githubDefaultBaseURL
	}
	u, err := url.Parse(base)
	if base == "" || err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Opaque != "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return httpClient{}, ErrInvalidConfig
	}
	if badInput(cfg.Owner, `/\?#`) || badInput(cfg.Repo, `/\?#`) || cfg.PageLimit < 0 || cfg.MaxPages < 0 || cfg.MaxResponseBytes < 0 {
		return httpClient{}, ErrInvalidConfig
	}
	cli := http.Client{}
	if cfg.HTTPClient != nil {
		cli = *cfg.HTTPClient
	}
	if cli.Timeout == 0 {
		cli.Timeout = defaultHTTPTimeout
	}
	cli.CheckRedirect = func(*http.Request, []*http.Request) error { return ErrRedirectRefused }
	p := "/api/v1/repos/"
	if gh {
		p = "/repos/"
	}
	return httpClient{
		github: gh, baseURL: strings.TrimRight(u.String(), "/"),
		repoBase: p + url.PathEscape(cfg.Owner) + "/" + url.PathEscape(cfg.Repo),
		token:    cfg.Token, tokenFunc: cfg.TokenFunc, client: &cli,
		pageLimit: cmp.Or(cfg.PageLimit, DefaultPageLimit),
		maxPages:  cmp.Or(cfg.MaxPages, DefaultMaxPages),
		maxBytes:  cmp.Or(cfg.MaxResponseBytes, MaxResponseBytes),
	}, nil
}

func badInput(s, bad string) bool {
	return s == "" || s == "." || strings.Contains(s, "..") || strings.ContainsAny(s, bad) ||
		strings.IndexFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0
}

func validSHA(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := range 40 {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func scrubUserinfo(s string) string {
	var b strings.Builder
	i := 0
	for i < len(s) {
		idx := strings.Index(s[i:], "://")
		if idx < 0 {
			b.WriteString(s[i:])
			break
		}
		start := i + idx + 3
		b.WriteString(s[i:start])
		end := len(s)
		for j := start; j < len(s); j++ {
			c := s[j]
			if c == '/' || c == '?' || c == '#' || c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '"' || c == '\'' {
				end = j
				break
			}
		}
		if at := strings.LastIndexByte(s[start:end], '@'); at >= 0 {
			b.WriteString("[REDACTED]@")
			b.WriteString(s[start+at+1 : end])
		} else {
			b.WriteString(s[start:end])
		}
		i = end
	}
	return b.String()
}

func (c *httpClient) getJSON(ctx context.Context, path string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrInvalidConfig, scrubUserinfo(err.Error()))
	}
	acc, auth := "application/json", "token "
	if c.github {
		acc, auth = "application/vnd.github+json", "Bearer "
		req.Header.Set("X-GitHub-Api-Version", githubAPIVersion)
	}
	req.Header.Set("Accept", acc)
	token := c.token
	if c.tokenFunc != nil {
		tok, tokErr := c.tokenFunc(ctx)
		if tokErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("%w: token provider: %s", ErrUnavailable, scrubUserinfo(tokErr.Error()))
		}
		token = tok
	}
	if token != "" {
		req.Header.Set("Authorization", auth+token)
	}
	resp, err := c.client.Do(req)
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	if err != nil {
		if errors.Is(err, ErrRedirectRefused) {
			return ErrRedirectRefused
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: %s", ErrUnavailable, scrubUserinfo(err.Error()))
	}
	if err := mapStatus(resp); err != nil {
		return err
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: %s", ErrUnavailable, scrubUserinfo(err.Error()))
	}
	if int64(len(body)) > c.maxBytes {
		return fmt.Errorf("%w: >%d", ErrResponseTooLarge, c.maxBytes)
	}
	if err := jsonv2.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("%w: %v", ErrBadSchema, err)
	}
	return nil
}

func mapStatus(r *http.Response) error {
	s := r.StatusCode
	rl := strings.TrimSpace(r.Header.Get("X-RateLimit-Remaining")) == "0" || strings.TrimSpace(r.Header.Get("Retry-After")) != ""
	switch {
	case s == 200:
		return nil
	case s == 401 || (s == 403 && !rl):
		return fmt.Errorf("%w: %d", ErrUnauthorized, s)
	case s == 404:
		return fmt.Errorf("%w: %d", ErrNotFound, s)
	case s == 403 || s == 429 || (s >= 500 && s <= 599):
		return fmt.Errorf("%w: %d", ErrUnavailable, s)
	default:
		return fmt.Errorf("%w: status %d", ErrBadSchema, s)
	}
}

func (c *httpClient) pageValues(page int) url.Values {
	q := url.Values{"page": {strconv.Itoa(page)}}
	if c.github {
		q.Set("per_page", strconv.Itoa(c.pageLimit))
	} else {
		q.Set("limit", strconv.Itoa(c.pageLimit))
	}
	return q
}

func (c *httpClient) BranchHead(ctx context.Context, branch string) (BranchHead, error) {
	if badInput(branch, `\?#`) {
		return BranchHead{}, fmt.Errorf("%w: %q", ErrInvalidRef, branch)
	}
	var raw struct {
		Commit struct {
			ID  string `json:"id"`
			SHA string `json:"sha"`
		} `json:"commit"`
		Protected           *bool    `json:"protected"`
		EnableStatusCheck   *bool    `json:"enable_status_check"`
		StatusCheckContexts []string `json:"status_check_contexts"`
		Protection          *struct {
			Enabled              *bool `json:"enabled"`
			RequiredStatusChecks *struct {
				Contexts []string `json:"contexts"`
			} `json:"required_status_checks"`
		} `json:"protection"`
	}
	if err := c.getJSON(ctx, c.repoBase+"/branches/"+url.PathEscape(branch), &raw); err != nil {
		return BranchHead{}, err
	}
	if raw.Protected == nil {
		return BranchHead{}, ErrBadSchema
	}
	sha, req := raw.Commit.ID, []string(nil)
	if c.github {
		sha = raw.Commit.SHA
		if *raw.Protected {
			if raw.Protection == nil {
				return BranchHead{}, ErrBadSchema
			}
			if raw.Protection.Enabled != nil && !*raw.Protection.Enabled {
				return BranchHead{}, ErrBadSchema
			}
			if raw.Protection.RequiredStatusChecks != nil {
				if raw.Protection.RequiredStatusChecks.Contexts == nil {
					return BranchHead{}, ErrBadSchema
				}
				req = raw.Protection.RequiredStatusChecks.Contexts
			}
		}
	} else if *raw.Protected {
		if raw.EnableStatusCheck == nil || (*raw.EnableStatusCheck && raw.StatusCheckContexts == nil) {
			return BranchHead{}, ErrBadSchema
		}
		if *raw.EnableStatusCheck {
			req = raw.StatusCheckContexts
		}
	}
	if !validSHA(sha) {
		return BranchHead{}, ErrBadSchema
	}
	out := make([]string, len(req))
	copy(out, req)
	slices.Sort(out)
	return BranchHead{branch, sha, *raw.Protected, out}, nil
}

func (c *httpClient) Commits(ctx context.Context, ref string, limit int) ([]CommitInfo, error) {
	if badInput(ref, `\?#`) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidRef, ref)
	}
	want := limit
	if want <= 0 {
		want = c.pageLimit
	}
	expectSHA, anchor := validSHA(ref), ref
	seen, out := make(map[string]bool), make([]CommitInfo, 0, min(want, c.pageLimit))
	for page := 1; ; page++ {
		if page > c.maxPages {
			return nil, ErrBadSchema
		}
		q := c.pageValues(page)
		q.Set("sha", anchor)
		if !c.github {
			q.Set("stat", "false")
			q.Set("verification", "false")
			q.Set("files", "false")
		}
		var raw []struct {
			SHA    string `json:"sha"`
			Commit struct {
				Committer struct {
					Date string `json:"date"`
				} `json:"committer"`
			} `json:"commit"`
			Parents *[]struct {
				SHA string `json:"sha"`
			} `json:"parents"`
		}
		if err := c.getJSON(ctx, c.repoBase+"/commits?"+q.Encode(), &raw); err != nil {
			return nil, err
		}
		if raw == nil || len(raw) > c.pageLimit || (page == 1 && expectSHA && (len(raw) == 0 || raw[0].SHA != ref)) {
			return nil, ErrBadSchema
		}
		for _, it := range raw {
			ts, err := time.Parse(time.RFC3339Nano, it.Commit.Committer.Date)
			if !validSHA(it.SHA) || err != nil || seen[it.SHA] || it.Parents == nil {
				return nil, ErrBadSchema
			}
			seen[it.SHA] = true
			ps := make([]string, len(*it.Parents))
			for i, p := range *it.Parents {
				if !validSHA(p.SHA) {
					return nil, ErrBadSchema
				}
				ps[i] = p.SHA
			}
			out = append(out, CommitInfo{it.SHA, ts.UTC(), ps})
			if len(out) == want {
				return out, nil
			}
		}
		if page == 1 && !expectSHA && len(raw) > 0 {
			anchor = raw[0].SHA
		}
		if len(raw) < c.pageLimit {
			return out, nil
		}
	}
}

// CompareStatus returns the forge compare relationship ("ahead", "behind",
// "identical", or "diverged") from base to head. It accepts GitHub's explicit
// status field and also derives the relationship for status-less Forgejo/Gitea
// responses via merge_base_commit or symmetric total_commits.
func (c *httpClient) CompareStatus(ctx context.Context, base, head string) (string, error) {
	if !validSHA(base) || !validSHA(head) {
		return "", ErrInvalidRef
	}
	var raw struct {
		Status          string `json:"status"`
		TotalCommits    *int   `json:"total_commits"`
		MergeBaseCommit *struct {
			SHA string `json:"sha"`
		} `json:"merge_base_commit"`
	}
	if err := c.getJSON(ctx, c.repoBase+"/compare/"+base+"..."+head, &raw); err != nil {
		return "", err
	}
	switch raw.Status {
	case "ahead", "behind", "identical", "diverged":
		return raw.Status, nil
	case "":
		if raw.MergeBaseCommit != nil {
			mb := raw.MergeBaseCommit.SHA
			if !validSHA(mb) {
				return "", ErrBadSchema
			}
			switch {
			case mb == base && mb == head:
				return "identical", nil
			case mb == base:
				return "ahead", nil
			case mb == head:
				return "behind", nil
			default:
				return "diverged", nil
			}
		}
		if raw.TotalCommits == nil || *raw.TotalCommits < 0 {
			return "", ErrBadSchema
		}
		var rev struct {
			TotalCommits *int `json:"total_commits"`
		}
		if err := c.getJSON(ctx, c.repoBase+"/compare/"+head+"..."+base, &rev); err != nil {
			return "", err
		}
		if rev.TotalCommits == nil || *rev.TotalCommits < 0 {
			return "", ErrBadSchema
		}
		fwd, bwd := *raw.TotalCommits, *rev.TotalCommits
		switch {
		case fwd == 0 && bwd == 0:
			return "identical", nil
		case fwd > 0 && bwd == 0:
			return "ahead", nil
		case fwd == 0 && bwd > 0:
			return "behind", nil
		default:
			return "diverged", nil
		}
	default:
		return "", ErrBadSchema
	}
}

// CompareCommits returns the commits reachable from head that are not
// reachable from base (Ancestors(head) \ Ancestors(base)) via the forge
// compare endpoint. It fails closed if the response omits commits or truncates
// total_commits.
func (c *httpClient) CompareCommits(ctx context.Context, base, head string) ([]CommitInfo, error) {
	if !validSHA(base) || !validSHA(head) {
		return nil, ErrInvalidRef
	}
	var raw struct {
		Status       string `json:"status"`
		TotalCommits *int   `json:"total_commits"`
		Commits      []struct {
			SHA    string `json:"sha"`
			Commit struct {
				Committer struct {
					Date string `json:"date"`
				} `json:"committer"`
			} `json:"commit"`
			Parents *[]struct {
				SHA string `json:"sha"`
			} `json:"parents"`
		} `json:"commits"`
	}
	if err := c.getJSON(ctx, c.repoBase+"/compare/"+base+"..."+head, &raw); err != nil {
		return nil, err
	}
	if raw.Commits == nil || raw.TotalCommits == nil || *raw.TotalCommits < 0 {
		return nil, ErrBadSchema
	}
	if *raw.TotalCommits != len(raw.Commits) {
		return nil, fmt.Errorf("%w: compare truncated (%d of %d commits)", ErrUnavailable, len(raw.Commits), *raw.TotalCommits)
	}
	switch raw.Status {
	case "identical", "behind":
		if *raw.TotalCommits != 0 || len(raw.Commits) != 0 {
			return nil, ErrBadSchema
		}
		return []CommitInfo{}, nil
	case "ahead", "diverged":
		if *raw.TotalCommits == 0 || len(raw.Commits) == 0 {
			return nil, ErrBadSchema
		}
	case "":
		if len(raw.Commits) == 0 {
			return []CommitInfo{}, nil
		}
	default:
		return nil, ErrBadSchema
	}
	seen := make(map[string]bool, len(raw.Commits))
	out := make([]CommitInfo, 0, len(raw.Commits))
	for _, it := range raw.Commits {
		ts, err := time.Parse(time.RFC3339Nano, it.Commit.Committer.Date)
		if !validSHA(it.SHA) || err != nil || seen[it.SHA] || it.Parents == nil {
			return nil, ErrBadSchema
		}
		seen[it.SHA] = true
		ps := make([]string, len(*it.Parents))
		for i, p := range *it.Parents {
			if !validSHA(p.SHA) {
				return nil, ErrBadSchema
			}
			ps[i] = p.SHA
		}
		out = append(out, CommitInfo{it.SHA, ts.UTC(), ps})
	}
	if !seen[head] {
		return nil, ErrBadSchema
	}
	return out, nil
}

func (c *httpClient) paginate(chkState bool, step func(page int) (int, string, int, error)) error {
	var expTot, seen int
	var expState string
	for page := 1; ; page++ {
		if page > c.maxPages {
			return ErrBadSchema
		}
		tot, st, n, err := step(page)
		if err != nil {
			return err
		}
		if page == 1 {
			expTot, expState = tot, st
		} else if tot != expTot || (chkState && st != expState) {
			return ErrBadSchema
		}
		if n > c.pageLimit || (tot > 0 && n == 0) || seen+n > tot {
			return ErrBadSchema
		}
		if seen += n; seen == tot {
			return nil
		}
		if n < c.pageLimit {
			return ErrBadSchema
		}
	}
}

func (c *httpClient) CheckVerdict(ctx context.Context, ref string) (CheckSummary, error) {
	if !validSHA(ref) {
		return CheckSummary{}, ErrInvalidRef
	}
	var checks []CheckContext
	var topState string
	err := c.paginate(true, func(page int) (int, string, int, error) {
		var raw struct {
			State      string `json:"state"`
			TotalCount *int   `json:"total_count"`
			Statuses   []struct {
				Context string `json:"context"`
				Status  string `json:"status"`
				State   string `json:"state"`
			} `json:"statuses"`
		}
		if err := c.getJSON(ctx, c.repoBase+"/commits/"+ref+"/status?"+c.pageValues(page).Encode(), &raw); err != nil {
			return 0, "", 0, err
		}
		if raw.TotalCount == nil || *raw.TotalCount < 0 || raw.Statuses == nil || (*raw.TotalCount > 0 && raw.State == "") {
			return 0, "", 0, ErrBadSchema
		}
		if raw.State != "" {
			if _, _, err := mapStatusState(raw.State, !c.github); err != nil {
				return 0, "", 0, err
			}
		}
		if page == 1 {
			topState = raw.State
		}
		for _, s := range raw.Statuses {
			name, st, wrong := strings.TrimSpace(s.Context), s.Status, s.State
			if c.github {
				st, wrong = s.State, s.Status
			}
			if name == "" || wrong != "" {
				return 0, "", 0, ErrBadSchema
			}
			v, run, err := mapStatusState(st, !c.github)
			if err != nil {
				return 0, "", 0, err
			}
			checks = append(checks, CheckContext{name, v, run})
		}
		return *raw.TotalCount, raw.State, len(raw.Statuses), nil
	})
	if err != nil {
		return CheckSummary{}, err
	}
	if len(checks) > 0 {
		if topV, _, _ := mapStatusState(topState, !c.github); topV != aggregateVerdict(ref, checks).Verdict {
			return CheckSummary{}, ErrBadSchema
		}
	} else if topState != "" && topState != "pending" {
		return CheckSummary{}, ErrBadSchema
	}
	if c.github {
		pass1, total, err := c.fetchCheckRuns(ctx, ref)
		if err != nil {
			return CheckSummary{}, err
		}
		if total > c.pageLimit {
			pass2, total2, err := c.fetchCheckRuns(ctx, ref)
			if err != nil {
				return CheckSummary{}, err
			}
			if total2 != total || !maps.Equal(pass1, pass2) {
				return CheckSummary{}, ErrUnavailable
			}
		}
		type entry struct {
			id int64
			cc CheckContext
		}
		byName := make(map[string]entry)
		for id, r := range pass1 {
			v, run, _ := mapCheckRun(r.status, r.conclusion)
			if p, ok := byName[r.name]; !ok || id > p.id {
				byName[r.name] = entry{id, CheckContext{r.name, v, run}}
			}
		}
		for _, e := range byName {
			checks = append(checks, e.cc)
		}
	}
	return aggregateVerdict(ref, checks), nil
}

type runSnap struct{ name, status, conclusion string }

func (c *httpClient) fetchCheckRuns(ctx context.Context, ref string) (map[int64]runSnap, int, error) {
	runs := make(map[int64]runSnap)
	var total int
	err := c.paginate(false, func(page int) (int, string, int, error) {
		var raw struct {
			TotalCount *int `json:"total_count"`
			CheckRuns  []struct {
				ID         *int64 `json:"id"`
				Name       string `json:"name"`
				Status     string `json:"status"`
				Conclusion string `json:"conclusion"`
			} `json:"check_runs"`
		}
		if err := c.getJSON(ctx, c.repoBase+"/commits/"+ref+"/check-runs?"+c.pageValues(page).Encode(), &raw); err != nil {
			return 0, "", 0, err
		}
		if raw.TotalCount == nil || *raw.TotalCount < 0 || raw.CheckRuns == nil {
			return 0, "", 0, ErrBadSchema
		}
		for _, r := range raw.CheckRuns {
			name := strings.TrimSpace(r.Name)
			if _, _, err := mapCheckRun(r.Status, r.Conclusion); r.ID == nil || *r.ID < 0 || name == "" || err != nil {
				return 0, "", 0, ErrBadSchema
			}
			if _, dup := runs[*r.ID]; dup {
				return 0, "", 0, ErrBadSchema
			}
			runs[*r.ID] = runSnap{name, r.Status, r.Conclusion}
		}
		total = *raw.TotalCount
		return total, "", len(raw.CheckRuns), nil
	})
	if err != nil {
		return nil, 0, err
	}
	return runs, total, nil
}

func mapStatusState(st string, warn bool) (contract.Verdict, bool, error) {
	switch st {
	case "success":
		return contract.VerdictPass, false, nil
	case "pending":
		return contract.VerdictNotRun, true, nil
	case "failure", "error":
		return contract.VerdictFail, false, nil
	case "warning":
		if warn {
			return contract.VerdictFail, false, nil
		}
	}
	return "", false, fmt.Errorf("%w: status %q", ErrBadSchema, st)
}

func mapCheckRun(st, conc string) (contract.Verdict, bool, error) {
	if st == "" {
		return "", false, fmt.Errorf("%w: empty status", ErrBadSchema)
	}
	if st != "completed" {
		return contract.VerdictNotRun, true, nil
	}
	switch conc {
	case "success", "neutral", "skipped":
		return contract.VerdictPass, false, nil
	case "failure", "timed_out", "action_required", "cancelled", "stale", "startup_failure":
		return contract.VerdictFail, false, nil
	}
	return "", false, fmt.Errorf("%w: conclusion %q", ErrBadSchema, conc)
}

func aggregateVerdict(ref string, checks []CheckContext) CheckSummary {
	out := make([]CheckContext, len(checks))
	copy(out, checks)
	slices.SortFunc(out, func(a, b CheckContext) int {
		if d := cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Verdict, b.Verdict)); d != 0 {
			return d
		}
		if a.Running == b.Running {
			return 0
		}
		if a.Running {
			return 1
		}
		return -1
	})
	var fail, unavail, notRun, running bool
	for _, ch := range out {
		running = running || ch.Running
		switch ch.Verdict {
		case contract.VerdictFail:
			fail = true
		case contract.VerdictUnavailable:
			unavail = true
		case contract.VerdictNotRun:
			notRun = true
		}
	}
	v := contract.VerdictPass
	switch {
	case fail:
		v = contract.VerdictFail
	case unavail:
		v = contract.VerdictUnavailable
	case running || notRun || len(out) == 0:
		v = contract.VerdictNotRun
	}
	return CheckSummary{ref, v, running, out}
}
