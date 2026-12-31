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
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
)

func TestScopeSupervisorHelper(t *testing.T) {
	if os.Getenv("GO_WANT_SCOPE_SUPERVISOR") != "1" {
		return
	}
	dir := os.Args[len(os.Args)-1]
	switch os.Getenv("DG_SUP_MODE") {
	case "crash-sup":
		if _, ok, err := tryLockFile(filepath.Join(dir, supervisorLockFile)); err != nil || !ok {
			os.Exit(97)
		}
		signalReady()
		os.Exit(99)
	case "exit-early":
		os.Exit(98)
	default:
		if RunSupervisor(dir) != nil {
			os.Exit(2)
		}
		os.Exit(0)
	}
}

func TestScopeDriverHelper(t *testing.T) {
	if os.Getenv("GO_WANT_SCOPE_DRIVER") != "1" {
		return
	}
	mode, marker, id := os.Getenv("DG_MODE"), os.Getenv("DG_MARKER"), os.Getenv("DG_REQ_ID")
	if mode != "gc-child" {
		if os.Args[len(os.Args)-1] != string(driver.VerbRun) {
			os.Exit(90)
		}
		_, _ = io.ReadAll(os.Stdin)
	}
	writeOK := func() {
		b, err := driver.MarshalResponse(driver.Response{
			Protocol: driver.ProtocolVersion, Verb: driver.VerbRun, RequestID: id,
			Outcome: contract.OutcomeOK, State: contract.StateSucceeded,
		})
		if err != nil {
			os.Exit(91)
		}
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	notifyTerm := func() chan os.Signal {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, termSignal)
		if marker != "" {
			_ = os.WriteFile(marker, []byte("ready"), 0o600)
		}
		return ch
	}
	switch mode {
	case "ok":
		writeOK()
	case "slow":
		time.Sleep(250 * time.Millisecond)
		writeOK()
	case "no-term":
		notifyTerm()
		select {}
	case "big-on-term":
		<-notifyTerm()
		_, _ = os.Stdout.Write(bytes.Repeat([]byte("a"), 1024))
	case "flood":
		for chunk := bytes.Repeat([]byte("e"), 1024); ; {
			_, _ = os.Stderr.Write(chunk)
		}
	case "grandchild":
		exe, err := os.Executable()
		if err != nil {
			os.Exit(92)
		}
		c := exec.Command(exe, "-test.run=^TestScopeDriverHelper$")
		c.Env = []string{"GO_WANT_SCOPE_DRIVER=1", "DG_MODE=gc-child", "DG_MARKER=" + marker}
		if c.Start() != nil {
			os.Exit(93)
		}
		writeOK()
	case "gc-child":
		time.Sleep(150 * time.Millisecond)
		_ = os.WriteFile(marker, []byte("done"), 0o600)
	case "bad":
		writeOK()
		os.Exit(1)
	case "big":
		_, _ = os.Stdout.Write(bytes.Repeat([]byte("o"), 1024))
	default:
		os.Exit(90)
	}
	os.Exit(0)
}

func testReq(id string) driver.Request {
	return driver.Request{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbRun, RequestID: id,
		Operation: "deploy", Target: "staging", Resources: []string{"host:node-a.example.test"},
	}
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	for dl := time.Now().Add(timeout); time.Now().Before(dl); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatal(msg)
}

func TestScope(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	baseCfg := Config{
		StateDir: dir, SupervisorCommand: exe,
		SupervisorArgs: []string{"-test.run=^TestScopeSupervisorHelper$"},
		SupervisorEnv:  []string{"GO_WANT_SCOPE_SUPERVISOR=1"}, PollInterval: 15 * time.Millisecond,
	}
	if !pgSupported {
		if _, err := NewManager(baseCfg); !errors.Is(err, ErrBackendUnavailable) {
			t.Fatalf("NewManager=%v", err)
		}
		if err := RunSupervisor(dir); !errors.Is(err, ErrBackendUnavailable) {
			t.Fatalf("RunSupervisor=%v", err)
		}
		return
	}

	mkMgr := func(supMode string) *Manager {
		t.Helper()
		cfg := baseCfg
		cfg.SupervisorEnv = []string{"GO_WANT_SCOPE_SUPERVISOR=1", "DG_SUP_MODE=" + supMode}
		m, err := NewManager(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	mkSpec := func(id, mode, marker string) ExecSpec {
		env := []string{"GO_WANT_SCOPE_DRIVER=1", "DG_MODE=" + mode, "DG_REQ_ID=" + id}
		if marker != "" {
			env = append(env, "DG_MARKER="+marker)
		}
		return ExecSpec{Command: exe, Args: []string{"-test.run=^TestScopeDriverHelper$"}, Env: env, TeardownGrace: 150 * time.Millisecond}
	}
	waitFile := func(p string) {
		t.Helper()
		waitUntil(t, 2*time.Second, func() bool { _, e := os.Stat(p); return e == nil }, "timeout waiting for "+p)
	}
	waitDead := func(m *Manager, id string) {
		t.Helper()
		waitUntil(t, 5*time.Second, func() bool {
			live, e := m.ListLive(context.Background())
			if e != nil {
				t.Fatalf("ListLive: %v", e)
			}
			return !live[id]
		}, id+" still live")
	}

	ctx, m1, m2 := context.Background(), mkMgr("run"), mkMgr("run")

	t.Run("happy-path", func(t *testing.T) {
		id := "req-happy"
		h, err := m1.Start(ctx, id, mkSpec(id, "ok", ""), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		r, err := h.Wait(ctx)
		if err != nil || r.ExitCode != 0 || r.ExitState != ExitProven || r.Response == nil || r.Response.State != contract.StateSucceeded {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
		if _, err := os.Stat(r.StdoutPath); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(r.StderrPath); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("detached-survival", func(t *testing.T) {
		id := "req-survive"
		h, err := m1.Start(ctx, id, mkSpec(id, "slow", ""), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		wctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		if _, err := h.Wait(wctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Wait(short)=%v", err)
		}
		if live, err := m2.ListLive(ctx); err != nil || !live[id] {
			t.Fatalf("ListLive=(%v, %v)", live, err)
		}
		rh, live, err := m2.Reattach(ctx, id)
		if err != nil || !live || rh == nil {
			t.Fatalf("Reattach=(%v, %t, %v)", rh, live, err)
		}
		r, err := rh.Wait(ctx)
		if err != nil || r.ExitCode != 0 || r.ExitState != ExitProven || r.Response == nil || r.Response.State != contract.StateSucceeded {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
	})

	t.Run("grandchild-drain", func(t *testing.T) {
		id, marker := "req-grandchild", filepath.Join(t.TempDir(), "gc.done")
		h, err := m1.Start(ctx, id, mkSpec(id, "grandchild", marker), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		if r, err := h.Wait(ctx); err != nil || r.ExitCode != 0 || r.ExitState != ExitProven {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
		if b, err := os.ReadFile(marker); err != nil || string(b) != "done" {
			t.Fatalf("marker=(%q, %v)", b, err)
		}
	})

	t.Run("cross-manager-stop-idempotent", func(t *testing.T) {
		id, marker := "req-stop", filepath.Join(t.TempDir(), "ready")
		if _, err := m1.Start(ctx, id, mkSpec(id, "no-term", marker), testReq(id)); err != nil {
			t.Fatal(err)
		}
		waitFile(marker)
		rh, live, err := m2.Reattach(ctx, id)
		if err != nil || !live || rh == nil {
			t.Fatalf("Reattach=(%v, %t, %v)", rh, live, err)
		}
		if err := m2.Stop(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := m2.Stop(ctx, id); err != nil {
			t.Fatal(err)
		}
		if r, err := rh.Wait(ctx); err != nil || !r.Stopped || r.ExitState != ExitProven {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
	})

	t.Run("interrupted-stop-completes", func(t *testing.T) {
		id, marker := "req-stop-file", filepath.Join(t.TempDir(), "ready")
		h, err := m1.Start(ctx, id, mkSpec(id, "no-term", marker), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		waitFile(marker)
		if err := writeFileAtomic(filepath.Join(m1.scopeDir(id), stopRequestedFile), []byte("1\n")); err != nil {
			t.Fatal(err)
		}
		if r, err := h.Wait(ctx); err != nil || !r.Stopped || r.ExitState != ExitProven {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
	})

	t.Run("daemon-independent-stderr-cap", func(t *testing.T) {
		id, s := "req-flood", mkSpec("req-flood", "flood", "")
		s.MaxStderrBytes = 256
		h, err := m1.Start(ctx, id, s, testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		wctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancel()
		_, _ = h.Wait(wctx)
		waitDead(m2, id)
		rh, live, err := m2.Reattach(ctx, id)
		if err != nil || live || rh == nil {
			t.Fatalf("Reattach=(%v, %t, %v)", rh, live, err)
		}
		r, err := rh.Wait(ctx)
		if !errors.Is(err, ErrOutputTooLarge) || !r.StderrTruncated {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
		if fi, err := os.Stat(r.StderrPath); err != nil || fi.Size() > 256 {
			t.Fatalf("stderr=(%v, %v)", fi, err)
		}
	})

	t.Run("big-on-term", func(t *testing.T) {
		id, marker := "req-big-term", filepath.Join(t.TempDir(), "ready")
		s := mkSpec(id, "big-on-term", marker)
		s.MaxOutputBytes = 256
		h, err := m1.Start(ctx, id, s, testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		waitFile(marker)
		if err := m2.Stop(ctx, id); err != nil {
			t.Fatal(err)
		}
		if r, err := h.Wait(ctx); err != nil || !r.Stopped || !r.StdoutTruncated {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
	})

	t.Run("contradiction-and-oversized-stdout", func(t *testing.T) {
		hBad, err := m1.Start(ctx, "req-bad", mkSpec("req-bad", "bad", ""), testReq("req-bad"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := hBad.Wait(ctx); !errors.Is(err, driver.ErrResponseContradiction) {
			t.Fatalf("Wait(bad)=%v", err)
		}
		s := mkSpec("req-big", "big", "")
		s.MaxOutputBytes = 128
		hBig, err := m1.Start(ctx, "req-big", s, testReq("req-big"))
		if err != nil {
			t.Fatal(err)
		}
		r, err := hBig.Wait(ctx)
		if !errors.Is(err, ErrOutputTooLarge) || !r.StdoutTruncated {
			t.Fatalf("Wait(big)=(%+v, %v)", r, err)
		}
		if fi, err := os.Stat(r.StdoutPath); err != nil || fi.Size() > 128 {
			t.Fatalf("stdout=(%v, %v)", fi, err)
		}
	})

	t.Run("confirmed-supervisor-loss", func(t *testing.T) {
		id, mCrash := "req-crash", mkMgr("crash-sup")
		h, err := mCrash.Start(ctx, id, mkSpec(id, "ok", ""), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		waitDead(mCrash, id)
		if rh, live, err := mCrash.Reattach(ctx, id); err != nil || live || rh != nil {
			t.Fatalf("Reattach=(%v, %t, %v)", rh, live, err)
		}
		if _, err := h.Wait(ctx); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("Wait=%v", err)
		}
		if err := mCrash.Stop(ctx, id); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("Stop=%v", err)
		}
	})

	t.Run("validation-and-cleanup", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := m1.Start(cctx, "req-canceled", mkSpec("req-canceled", "ok", ""), testReq("req-canceled")); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled=%v", err)
		}
		if _, err := os.Stat(m1.scopeDir("req-canceled")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dir exists=%v", err)
		}
		for _, tc := range []struct {
			cfg  Config
			want error
		}{
			{Config{StateDir: "rel", SupervisorCommand: exe}, ErrInvalidConfig},
			{Config{StateDir: dir}, ErrInvalidConfig},
			{Config{StateDir: dir, SupervisorCommand: "sup"}, ErrInvalidConfig},
			{Config{StateDir: dir, SupervisorCommand: exe, SupervisorEnv: []string{"A=1\n2"}}, ErrInvalidConfig},
			{Config{StateDir: dir, SupervisorCommand: exe, SupervisorArgs: []string{"a\x00b"}}, ErrInvalidConfig},
			{Config{StateDir: dir, SupervisorCommand: exe, UnitPrefix: "../bad"}, ErrInvalidConfig},
			{Config{StateDir: dir, SupervisorCommand: exe, Backend: BackendSystemd}, ErrBackendUnavailable},
		} {
			if _, err := NewManager(tc.cfg); !errors.Is(err, tc.want) {
				t.Errorf("%+v: %v want %v", tc.cfg, err, tc.want)
			}
		}
		for _, tc := range []struct {
			id   string
			s    ExecSpec
			req  driver.Request
			want error
		}{
			{"../bad", mkSpec("x", "ok", ""), testReq("x"), ErrInvalidRequestID},
			{"req-a", mkSpec("req-a", "ok", ""), testReq("req-b"), ErrInvalidRequestID},
			{"req-rel", ExecSpec{Command: "drv"}, testReq("req-rel"), ErrInvalidConfig},
			{"req-dir", ExecSpec{Command: exe, Dir: "sub"}, testReq("req-dir"), ErrInvalidConfig},
			{"req-lim", ExecSpec{Command: exe, Limits: Limits{MemoryMax: "256M"}}, testReq("req-lim"), ErrBackendUnavailable},
			{"req-blim", ExecSpec{Command: exe, Limits: Limits{MemoryMax: "0M"}}, testReq("req-blim"), ErrInvalidConfig},
			{"req-happy", mkSpec("req-happy", "ok", ""), testReq("req-happy"), ErrScopeExists},
		} {
			if _, err := m1.Start(ctx, tc.id, tc.s, tc.req); !errors.Is(err, tc.want) {
				t.Errorf("%s: %v want %v", tc.id, err, tc.want)
			}
		}
		if _, err := mkMgr("exit-early").Start(ctx, "req-retry", mkSpec("req-retry", "ok", ""), testReq("req-retry")); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("exit-early=%v", err)
		}
		if h, err := m1.Start(ctx, "req-retry", mkSpec("req-retry", "ok", ""), testReq("req-retry")); err != nil {
			t.Fatalf("retry Start=%v", err)
		} else if r, err := h.Wait(ctx); err != nil || r.ExitCode != 0 {
			t.Fatalf("retry Wait=(%+v, %v)", r, err)
		}
		incState := t.TempDir()
		if err := os.MkdirAll(filepath.Join(incState, "scopes", "req-inc"), 0o700); err != nil {
			t.Fatal(err)
		}
		incCfg := baseCfg
		incCfg.StateDir = incState
		mInc, err := NewManager(incCfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mInc.ListLive(ctx); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("incomplete=%v", err)
		}
	})
}
