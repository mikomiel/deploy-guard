package scope

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
)

func TestScopeHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_SCOPE_HELPER") != "1" {
		return
	}
	if os.Getenv("SCOPE_HELPER_MODE") == "gc-child" {
		time.Sleep(250 * time.Millisecond)
		_ = os.WriteFile(os.Getenv("SCOPE_MARKER_FILE"), []byte("done"), 0o600)
		os.Exit(0)
	}
	v := driver.Verb(os.Args[len(os.Args)-1])
	raw, _ := io.ReadAll(os.Stdin)
	req, e := driver.DecodeRequest(raw)
	if e != nil || req.Verb != v {
		os.Exit(91)
	}
	r, c := driver.Response{Protocol: driver.ProtocolVersion, Verb: v, RequestID: req.RequestID, Outcome: contract.OutcomeOK, State: contract.StateSucceeded}, 0
	switch os.Getenv("SCOPE_HELPER_MODE") {
	case "ok":
		_, _ = os.Stderr.WriteString("ok\n")
	case "slow":
		time.Sleep(400 * time.Millisecond)
	case "big-on-term":
		ch := make(chan os.Signal, 2)
		signal.Notify(ch, syscall.SIGTERM)
		_, _ = os.Stderr.WriteString("nt\n")
		<-ch
		_, _ = os.Stdout.Write(bytes.Repeat([]byte("y"), 1024))
		time.Sleep(15 * time.Second)
	case "flood":
		for range 1500 {
			_, _ = os.Stderr.Write(bytes.Repeat([]byte("e"), 64))
			time.Sleep(10 * time.Millisecond)
		}
	case "no-term":
		signal.Notify(make(chan os.Signal, 2), syscall.SIGTERM)
		_, _ = os.Stderr.WriteString("nt\n")
		time.Sleep(15 * time.Second)
	case "grandchild":
		exe, _ := os.Executable()
		ch := exec.Command(exe, "-test.run=^TestScopeHelperProcess$", "run")
		ch.Env = []string{"PATH=" + os.Getenv("PATH"), "GO_WANT_SCOPE_HELPER=1", "SCOPE_HELPER_MODE=gc-child", "SCOPE_MARKER_FILE=" + os.Getenv("SCOPE_MARKER_FILE")}
		if e := ch.Start(); e != nil {
			os.Exit(92)
		}
	case "bad":
		c = 1
	case "big":
		_, _ = os.Stdout.Write(bytes.Repeat([]byte("x"), 1024))
		os.Exit(0)
	}
	b, _ := driver.MarshalResponse(r)
	_, _ = os.Stdout.Write(b)
	os.Exit(c)
}

func chk(t *testing.T, ok bool, m string) {
	t.Helper()
	if !ok {
		t.Fatal(m)
	}
}
func hs(m string, max int, g time.Duration) ExecSpec {
	exe, _ := os.Executable()
	env := []string{"PATH=" + os.Getenv("PATH"), "GO_WANT_SCOPE_HELPER=1", "SCOPE_HELPER_MODE=" + m}
	if td := os.Getenv("TMPDIR"); td != "" && !strings.ContainsAny(td, "\x00\r\n") {
		env = append(env, "TMPDIR="+td)
	}
	return ExecSpec{Command: exe, Args: []string{"-test.run=^TestScopeHelperProcess$"}, Env: env, MaxOutputBytes: max, TeardownGrace: g}
}
func mgr(t *testing.T, d string) *Manager {
	m, e := NewManager(Config{StateDir: d, PollInterval: 20 * time.Millisecond})
	chk(t, e == nil, "NewManager")
	return m
}
func goRun(t *testing.T, m *Manager, id string, s ExecSpec) *Handle {
	h, e := m.Start(context.Background(), id, s, driver.Request{RequestID: id, Operation: "d", Target: "app.example.test"})
	chk(t, e == nil, id)
	return h
}

func TestProcessGroupLifecycle(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	m := mgr(t, dir)
	r, e := goRun(t, m, "ok", hs("ok", 0, 0)).Wait(ctx)
	b, eb := os.ReadFile(r.StderrPath)
	chk(t, e == nil && r.ExitCode == 0 && r.Response != nil && r.Response.State == contract.StateSucceeded && eb == nil && strings.Contains(string(b), "ok"), "ok")

	h2 := goRun(t, m, "slow", hs("slow", 0, 0))
	cc, can := context.WithTimeout(ctx, 50*time.Millisecond)
	defer can()
	_, e = h2.Wait(cc)
	chk(t, errors.Is(e, context.DeadlineExceeded), "cancel")
	m2 := mgr(t, dir)
	lv, e := m2.ListLive(ctx)
	chk(t, e == nil && lv["slow"] && !lv["ok"], "live")
	rh, ok, e := m2.Reattach(ctx, "slow")
	chk(t, e == nil && ok && rh != nil, "reattach")
	r, e = rh.Wait(ctx)
	chk(t, e == nil && r.Response != nil && r.Response.State == contract.StateSucceeded, "wait")

	ds := hs("no-term", 0, 0)
	pb, _ := driver.MarshalRequest(driver.Request{Protocol: driver.ProtocolVersion, Verb: driver.VerbRun, RequestID: "dead", Operation: "d"})
	dead := exec.Command(ds.Command, append(ds.Args, "run")...)
	dead.Env, dead.Stdin = ds.Env, bytes.NewReader(pb)
	chk(t, dead.Start() == nil, "dead start")
	_ = dead.Process.Kill()
	_, _ = dead.Process.Wait()
	_ = os.MkdirAll(filepath.Join(dir, "scopes", "dead"), 0o700)
	chk(t, writeJ(m2.sf("dead", "meta.json"), ScopeMeta{RequestID: "dead", Backend: BackendProcessGroup, PID: dead.Process.Pid, PGID: dead.Process.Pid}) == nil, "dead meta")
	lv, e = m2.ListLive(ctx)
	rh, ok, er := m2.Reattach(ctx, "dead")
	chk(t, e == nil && !lv["dead"] && er == nil && !ok && rh == nil, "dead")

	for _, tc := range []struct {
		id, mode string
		max      int
		tr       bool
	}{{"stop", "no-term", 0, false}, {"bigstop", "big-on-term", 128, true}} {
		h := goRun(t, m, tc.id, hs(tc.mode, tc.max, 150*time.Millisecond))
		time.Sleep(80 * time.Millisecond)
		chk(t, m.Stop(ctx, tc.id) == nil, tc.id)
		lv, e = m.ListLive(ctx)
		sr, ok, er := h.Result()
		b, eb = os.ReadFile(sr.StderrPath)
		_, ew := h.Wait(ctx)
		chk(t, e == nil && !lv[tc.id] && er == nil && ok && sr.Stopped && sr.StdoutTruncated == tc.tr && eb == nil && strings.Contains(string(b), "nt") && ew == nil, tc.id)
	}
	_, e = goRun(t, m, "bad", hs("bad", 0, 0)).Wait(ctx)
	chk(t, errors.Is(e, driver.ErrResponseContradiction), "bad")
	r, e = goRun(t, m, "big", hs("big", 128, 0)).Wait(ctx)
	chk(t, errors.Is(e, ErrOutputTooLarge) && r.StdoutTruncated, "big")

	mk := filepath.Join(dir, "gc-marker")
	gcs := hs("grandchild", 0, 0)
	gcs.Env = append(gcs.Env, "SCOPE_MARKER_FILE="+mk)
	r, e = goRun(t, m, "gc", gcs).Wait(ctx)
	mb, me := os.ReadFile(mk)
	lv, le := m.ListLive(ctx)
	chk(t, e == nil && r.ExitCode == 0 && me == nil && string(mb) == "done" && le == nil && !lv["gc"], "grandchild")
}

func TestCrossManagerFinalization(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	m1, m2 := mgr(t, dir), mgr(t, dir)

	h1 := goRun(t, m1, "xstop", hs("no-term", 0, 150*time.Millisecond))
	h2, ok, e := m2.Reattach(ctx, "xstop")
	chk(t, e == nil && ok && h2 != nil, "xstop reattach")
	time.Sleep(80 * time.Millisecond)
	chk(t, m2.Stop(ctx, "xstop") == nil, "xstop stop")
	lv, e := m2.ListLive(ctx)
	r1, e1 := h1.Wait(ctx)
	r2, e2 := h2.Wait(ctx)
	b, eb := os.ReadFile(r1.StderrPath)
	chk(t, e == nil && !lv["xstop"] && e1 == nil && r1.Stopped && e2 == nil && r2.Stopped && eb == nil && strings.Contains(string(b), "nt"), "xstop result")

	md := mgr(t, dir)
	md.reaperDelay = 200 * time.Millisecond
	dh := goRun(t, md, "delay", hs("slow", 0, 0))
	rh, ok, e := m2.Reattach(ctx, "delay")
	chk(t, e == nil && ok && rh != nil, "delay reattach")
	r, e := rh.Wait(ctx)
	chk(t, e == nil && r.ExitCode == 0 && r.Response != nil && r.Response.State == contract.StateSucceeded, "delay wait")
	_, e = dh.Wait(ctx)
	chk(t, e == nil, "delay owner wait")
}

func TestReviewRegressions(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	m := mgr(t, dir)
	selfPID, selfPGID := os.Getpid(), processPGID(os.Getpid())

	_ = os.MkdirAll(filepath.Join(dir, "scopes", "fin"), 0o700)
	chk(t, writeJ(m.sf("fin", "meta.json"), ScopeMeta{RequestID: "fin", Backend: BackendProcessGroup, PID: selfPID, PGID: selfPGID}) == nil, "fin meta")
	chk(t, writeJ(m.sf("fin", "result.json"), RunResult{RequestID: "fin", Stopped: true}) == nil, "fin result")
	chk(t, m.Stop(ctx, "fin") == nil, "fin stop")

	_ = os.MkdirAll(filepath.Join(dir, "scopes", "reuse"), 0o700)
	chk(t, writeJ(m.sf("reuse", "meta.json"), ScopeMeta{RequestID: "reuse", Backend: BackendProcessGroup, PID: selfPID, PGID: selfPGID, StartTicks: "1"}) == nil, "reuse meta")
	lv, e := m.ListLive(ctx)
	rh, ok, er := m.Reattach(ctx, "reuse")
	chk(t, e == nil && !lv["reuse"] && er == nil && !ok && rh == nil && m.Stop(ctx, "reuse") == nil, "reuse")

	tok := "0123456789abcdef0123456789abcdef"
	ps := hs("no-term", 0, 150*time.Millisecond)
	pb, _ := driver.MarshalRequest(driver.Request{Protocol: driver.ProtocolVersion, Verb: driver.VerbRun, RequestID: "pend", Operation: "d"})
	pc := exec.Command(ps.Command, append(ps.Args, "run")...)
	pc.Env, pc.Stdin = append(ps.Env, scopeTokenEnv+"="+tok), bytes.NewReader(pb)
	configureProcGroup(pc)
	chk(t, pc.Start() == nil, "pend start")
	defer func() { _ = pc.Process.Kill(); _, _ = pc.Process.Wait() }()
	_ = os.MkdirAll(filepath.Join(dir, "scopes", "pend"), 0o700)
	chk(t, writeJ(m.sf("pend", "meta.json"), ScopeMeta{RequestID: "pend", Backend: BackendProcessGroup, Pending: true, Token: tok, MaxOutputBytes: driver.MaxMessageBytes, MaxStderrBytes: 4 << 20, TeardownGraceNs: int64(150 * time.Millisecond)}) == nil, "pend meta")
	lv, e = m.ListLive(ctx)
	pm, found, me := readJ[ScopeMeta](m.sf("pend", "meta.json"))
	chk(t, e == nil && lv["pend"] && me == nil && found && !pm.Pending && pm.PID == pc.Process.Pid && pm.StartTicks != "", "pend list")
	rh, ok, er = m.Reattach(ctx, "pend")
	chk(t, er == nil && ok && rh != nil && m.Stop(ctx, "pend") == nil, "pend stop")
	lv, e = m.ListLive(ctx)
	chk(t, e == nil && !lv["pend"], "pend dead")

	cc, can := context.WithCancel(ctx)
	can()
	_, e = m.Start(cc, "canceled", hs("ok", 0, 0), driver.Request{RequestID: "canceled", Operation: "d"})
	_, se := os.Stat(filepath.Join(dir, "scopes", "canceled"))
	chk(t, errors.Is(e, context.Canceled) && errors.Is(se, os.ErrNotExist), "canceled")

	fs := hs("flood", 0, 150*time.Millisecond)
	fs.MaxStderrBytes = 256
	start := time.Now()
	r, e := goRun(t, m, "flood", fs).Wait(ctx)
	chk(t, errors.Is(e, ErrOutputTooLarge) && r.StderrTruncated && time.Since(start) < 2*time.Second, "flood")
	chk(t, resErr(RunResult{Stopped: true, StdoutTruncated: true}) == nil && errors.Is(resErr(RunResult{StderrTruncated: true}), ErrOutputTooLarge), "resErr")
}

func TestSystemdUnavailable(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	_, e := NewManager(Config{StateDir: dir, Backend: BackendSystemd})
	chk(t, errors.Is(e, ErrBackendUnavailable), "NewManager")
	m := mgr(t, dir)
	_ = os.MkdirAll(filepath.Join(dir, "scopes", "s1"), 0o700)
	chk(t, writeJ(m.sf("s1", "meta.json"), ScopeMeta{RequestID: "s1", Backend: BackendSystemd, UnitName: "dg-s1.service"}) == nil, "meta")
	_, e1 := m.ListLive(ctx)
	_, _, e2 := m.Reattach(ctx, "s1")
	chk(t, errors.Is(e1, ErrBackendUnavailable) && errors.Is(e2, ErrBackendUnavailable) && errors.Is(m.Stop(ctx, "s1"), ErrBackendUnavailable), "systemd")

	pdir := t.TempDir()
	pm := mgr(t, pdir)
	_ = os.MkdirAll(filepath.Join(pdir, "scopes", "p1"), 0o700)
	chk(t, writeJ(pm.sf("p1", "meta.json"), ScopeMeta{RequestID: "p1", Backend: BackendProcessGroup, Pending: true}) == nil, "p1 meta")
	_, e1 = pm.ListLive(ctx)
	_, _, e2 = pm.Reattach(ctx, "p1")
	chk(t, errors.Is(e1, ErrScopeNotLive) && errors.Is(e2, ErrScopeNotLive) && errors.Is(pm.Stop(ctx, "p1"), ErrScopeNotLive), "pending")

	mdir := t.TempDir()
	mm := mgr(t, mdir)
	_ = os.MkdirAll(filepath.Join(mdir, "scopes", "m1"), 0o700)
	_, e1 = mm.ListLive(ctx)
	_, _, e2 = mm.Reattach(ctx, "m1")
	chk(t, errors.Is(e1, ErrScopeNotLive) && errors.Is(e2, ErrScopeNotFound) && errors.Is(mm.Stop(ctx, "m1"), ErrScopeNotFound), "missing meta")
}

func TestValidation(t *testing.T) {
	ctx, m := context.Background(), mgr(t, t.TempDir())
	for _, id := range []string{"", "../x", "a/b", "a b", "bad\x00id"} {
		_, e := m.UnitName(id)
		chk(t, errors.Is(e, ErrInvalidRequestID), id)
	}
	_, e := m.Start(ctx, "a", hs("ok", 0, 0), driver.Request{RequestID: "b", Operation: "d"})
	chk(t, errors.Is(e, ErrInvalidRequestID), "mismatch")
	_, e = NewManager(Config{StateDir: "rel"})
	chk(t, errors.Is(e, ErrInvalidConfig), "rel")
	for _, s := range []ExecSpec{{Command: "d"}, {Command: "/usr/bin/true\n"}, {Command: "/usr/bin/true", Dir: "r"}, {Command: "/usr/bin/true", Dir: "/tmp\r"}, {Command: "/usr/bin/true", Env: []string{"A=1\n2"}}, {Command: "/usr/bin/true", Limits: Limits{MemoryMax: "0M"}}, {Command: "/usr/bin/true", Limits: Limits{MemoryHigh: "10X"}}, {Command: "/usr/bin/true", Limits: Limits{ProtectSystem: "ro"}}} {
		_, e = m.Start(ctx, "rv", s, driver.Request{RequestID: "rv", Operation: "d"})
		chk(t, errors.Is(e, ErrInvalidConfig), "spec")
	}
	for _, l := range []Limits{{MemoryMax: "512M"}, {MemoryHigh: "256M"}, {ProtectSystem: "true"}} {
		_, e = m.Start(ctx, "lim", ExecSpec{Command: "/usr/bin/true", Limits: l}, driver.Request{RequestID: "lim", Operation: "d"})
		chk(t, errors.Is(e, ErrBackendUnavailable), "limits")
	}
	_, e = m.Start(ctx, "retry", ExecSpec{Command: "/nonexistent/deploy-guard-driver"}, driver.Request{RequestID: "retry", Operation: "d"})
	chk(t, e != nil && !errors.Is(e, ErrScopeExists), "missing")
	r, e := goRun(t, m, "retry", hs("ok", 0, 0)).Wait(ctx)
	chk(t, e == nil && r.ExitCode == 0, "retry")
	goRun(t, m, "dup", hs("ok", 0, 0))
	_, e = m.Start(ctx, "dup", hs("ok", 0, 0), driver.Request{RequestID: "dup", Operation: "d"})
	chk(t, errors.Is(e, ErrScopeExists), "dup")
}
