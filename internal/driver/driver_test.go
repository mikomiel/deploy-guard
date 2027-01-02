package driver

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

type (
	R = Response
	Q = Request
	S = StageSpec
)

const (
	vP     = VerbPlan
	vR     = VerbRun
	vO     = VerbObserve
	vS     = VerbStop
	stOK   = contract.StateSucceeded
	stPart = contract.StatePartial
	stFail = contract.StateFailed
	stRun  = contract.StateRunning
	stCan  = contract.StateCanceled
	stRef  = contract.StateRefused
	oRef   = contract.OutcomeRefused
	cBusy  = contract.ContentionBusyRetryable
	hostA  = "host:node-a.example.test"
	hostB  = "host:node-b.example.test"
)

var (
	eS   = ErrInvalidStage
	eCyc = ErrStageCycle
	eReq = ErrInvalidRequest
	eP   = ErrInvalidProtocol
	eR   = ErrInvalidResponse
	eC   = ErrResponseContradiction
	eBig = ErrMessageTooLarge
)

func bReq(v Verb) Q {
	return Q{
		Protocol: ProtocolVersion, Verb: v, RequestID: "req-1", Operation: "deploy",
		Target: "staging", Resources: []string{hostB, hostA},
		Pins: map[string]string{"sha": "abc123"}, Params: map[string]jsontext.Value{"dry_run": jsontext.Value("false")},
	}
}

func bResp(v Verb) R {
	return R{Protocol: ProtocolVersion, Verb: v, RequestID: "req-1", Outcome: contract.OutcomeOK}
}

func ids(ss []S) []string {
	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = s.ID
	}
	return out
}

func TestVerb(t *testing.T) {
	for _, tc := range []struct {
		v      Verb
		ok, ro bool
	}{
		{vP, true, true}, {vR, true, false}, {vO, true, true}, {vS, true, false},
		{"", false, false}, {"apply", false, false},
	} {
		if tc.v.Valid() != tc.ok || tc.v.IsReadOnly() != tc.ro {
			t.Errorf("Verb(%q): valid=%t ro=%t", tc.v, tc.v.Valid(), tc.v.IsReadOnly())
		}
	}
}

func TestOrderStages(t *testing.T) {
	if e, err := OrderStages(nil); err != nil || e == nil || len(e) != 0 {
		t.Fatalf("nil: (%#v, %v)", e, err)
	}
	in := []S{
		{ID: "verify", DependsOn: []string{"b", "a"}, Resources: []string{"svc:web", "svc:api", "svc:web"}},
		{ID: "b", DependsOn: []string{"prep"}},
		{ID: "prep", Resources: []string{hostB, hostA}},
		{ID: "a", DependsOn: []string{"prep"}},
		{ID: "audit"},
	}
	got, err := OrderStages(in)
	want := []string{"prep", "b", "a", "verify", "audit"}
	if err != nil || !slices.Equal(ids(got), want) || !slices.Equal(got[3].Resources, []string{"svc:api", "svc:web"}) {
		t.Fatalf("order = (%v, %v)", ids(got), err)
	}
	if again, err := OrderStages(got); err != nil || !slices.Equal(ids(again), want) {
		t.Fatalf("idempotency: (%v, %v)", ids(again), err)
	}
	in[0].DependsOn[0], in[0].Resources[0] = "x", "x"
	if got[3].DependsOn[0] != "b" || got[3].Resources[0] != "svc:api" {
		t.Fatalf("aliased: %+v", got[3])
	}
	for _, tc := range []struct {
		n  string
		ss []S
		w  error
	}{
		{"empty-id", []S{{ID: ""}}, eS},
		{"space-id", []S{{ID: "a b"}}, eS},
		{"long-id", []S{{ID: strings.Repeat("a", 129)}}, eS},
		{"dup-id", []S{{ID: "a"}, {ID: "a"}}, eS},
		{"bad-name", []S{{ID: "a", Name: " x"}}, eS},
		{"bad-kind", []S{{ID: "a", Kind: "a\nb"}}, eS},
		{"empty-dep", []S{{ID: "a", DependsOn: []string{""}}}, eS},
		{"unknown-dep", []S{{ID: "a", DependsOn: []string{"z"}}}, eS},
		{"self-dep", []S{{ID: "a", DependsOn: []string{"a"}}}, eS},
		{"dup-dep", []S{{ID: "a"}, {ID: "b", DependsOn: []string{"a", "a"}}}, eS},
		{"bad-res", []S{{ID: "a", Resources: []string{" x "}}}, eS},
		{"cycle", []S{{ID: "a", DependsOn: []string{"b"}}, {ID: "b", DependsOn: []string{"a"}}}, eCyc},
		{"part-cyc", []S{{ID: "ok"}, {ID: "a", DependsOn: []string{"b"}}, {ID: "b", DependsOn: []string{"a"}}}, eCyc},
	} {
		if _, err := OrderStages(tc.ss); !errors.Is(err, tc.w) {
			t.Errorf("%s: %v", tc.n, err)
		}
	}
}

func TestPlanResources(t *testing.T) {
	venv, err := contract.ControllerVenvResource("ctrl.example.test")
	if err != nil {
		t.Fatal(err)
	}
	ss := []S{
		{ID: "b", DependsOn: []string{"a"}, Resources: []string{hostB, "svc:api"}},
		{ID: "a", Resources: []string{hostA, "svc:api"}},
	}
	got, err := PlanResources(ss, venv, hostA)
	want := []string{venv, hostA, hostB, "svc:api"}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got (%v, %v), want %v", got, err, want)
	}
	if _, err := PlanResources(nil); !errors.Is(err, contract.ErrEmptyResources) {
		t.Fatalf("nil: %v", err)
	}
	if _, err := PlanResources([]S{{ID: "a", DependsOn: []string{"a"}}}, venv); !errors.Is(err, eS) {
		t.Fatalf("bad: %v", err)
	}
}

func TestCodec(t *testing.T) {
	r1, r2 := bReq(vP), bReq(vP)
	r1.Pins, r2.Pins = map[string]string{"b": "2", "a": "1"}, map[string]string{"a": "1", "b": "2"}
	r1.Params = map[string]jsontext.Value{
		"big":    jsontext.Value("9007199254740993"),
		"neg":    jsontext.Value("-9007199254740993"),
		"nested": jsontext.Value(`{"b":9007199254740993,"a":-9007199254740993}`),
	}
	r2.Params = map[string]jsontext.Value{
		"nested": jsontext.Value(`{"a":-9007199254740993,"b":9007199254740993}`),
		"neg":    jsontext.Value("-9007199254740993"),
		"big":    jsontext.Value("9007199254740993"),
	}
	b1, err := MarshalRequest(r1)
	if err != nil {
		t.Fatal(err)
	}
	if b2, err := MarshalRequest(r2); err != nil || !bytes.Equal(b1, b2) {
		t.Fatalf("non-det: %v", err)
	}
	dec, err := DecodeRequest(b1)
	if err != nil || dec.RequestID != r1.RequestID {
		t.Fatalf("decReq: %v", err)
	}
	if string(dec.Params["big"]) != "9007199254740993" ||
		string(dec.Params["neg"]) != "-9007199254740993" ||
		string(dec.Params["nested"]) != `{"a":-9007199254740993,"b":9007199254740993}` {
		t.Fatalf("lossy params: %+v", dec.Params)
	}
	for _, badVal := range []jsontext.Value{nil, jsontext.Value("{bad")} {
		bad := bReq(vP)
		bad.Params = map[string]jsontext.Value{"x": badVal}
		if _, err := MarshalRequest(bad); !errors.Is(err, eReq) {
			t.Errorf("invalid param %q: %v", badVal, err)
		}
	}
	rs := bResp(vR)
	rs.State, rs.Pins = stOK, map[string]string{"z": "9", "a": "0"}
	rb, err := MarshalResponse(rs)
	if err != nil {
		t.Fatal(err)
	}
	if dec, err := DecodeResponse(rb); err != nil || dec.State != stOK {
		t.Fatalf("decResp: %v", err)
	}
	add := func(b []byte) []byte { return append(bytes.TrimSuffix(b, []byte("}")), []byte(`,"x":1}`)...) }
	big := bytes.Repeat([]byte("a"), MaxMessageBytes+1)
	r1.Reason, rs.Summary = string(big), string(big)
	for _, tc := range []struct {
		n string
		f func() error
		w error
	}{
		{"req-unk", func() error { _, e := DecodeRequest(add(b1)); return e }, eReq},
		{"req-trl", func() error { _, e := DecodeRequest(append(slices.Clone(b1), "{}"...)); return e }, eReq},
		{"rsp-unk", func() error { _, e := DecodeResponse(add(rb)); return e }, eR},
		{"rsp-trl", func() error { _, e := DecodeResponse(append(slices.Clone(rb), " true"...)); return e }, eR},
		{"m-req-b", func() error { _, e := MarshalRequest(r1); return e }, eBig},
		{"d-req-b", func() error { _, e := DecodeRequest(big); return e }, eBig},
		{"m-rsp-b", func() error { _, e := MarshalResponse(rs); return e }, eBig},
		{"d-rsp-b", func() error { _, e := DecodeResponse(big); return e }, eBig},
	} {
		if err := tc.f(); !errors.Is(err, tc.w) {
			t.Errorf("%s: %v", tc.n, err)
		}
	}
}

func TestValidateFor(t *testing.T) {
	p := bResp(vP)
	p.Stages, p.Resources = []S{{ID: "a"}, {ID: "b", DependsOn: []string{"a"}}}, []string{"a", "b"}
	rn := bResp(vR)
	rn.State, rn.UnresolvedPlans = stPart, []string{"p2"}
	rn.Steps = []StepResult{{StageID: "a", Verdict: contract.VerdictPass}}
	ob := bResp(vO)
	ob.State, ob.Observed = stOK, &ObserveStatus{ChildrenExited: true, State: stOK}
	st := bResp(vS)
	st.State = stCan
	for _, r := range []R{p, rn, ob, st} {
		if err := r.ValidateFor(bReq(r.Verb)); err != nil {
			t.Errorf("valid %s: %v", r.Verb, err)
		}
	}
	if err := bResp(vP).ValidateFor(Q{}); !errors.Is(err, eP) {
		t.Errorf("bad req: %v", err)
	}
	mkO := func(a, c bool, s contract.RequestState) *ObserveStatus {
		return &ObserveStatus{Alive: a, ChildrenExited: c, State: s}
	}
	for _, tc := range []struct {
		n string
		v Verb
		f func(*R)
		w error
	}{
		{"proto", vP, func(r *R) { r.Protocol = "v0" }, eP},
		{"verb", vP, func(r *R) { r.Verb = vR }, eR},
		{"id", vP, func(r *R) { r.RequestID = "req-2" }, eR},
		{"outcome", vP, func(r *R) { r.Outcome = "x" }, eR},
		{"cont-ok", vR, func(r *R) { r.State, r.Contention = stOK, cBusy }, eC},
		{"own-nocont", vR, func(r *R) { r.State, r.ContentionOwner = stFail, "o" }, eR},
		{"own-space", vR, func(r *R) { r.State, r.Contention, r.ContentionOwner = stFail, cBusy, " o" }, eR},
		{"non-canon", vP, func(r *R) { r.Resources = []string{"b", "a"} }, eR},
		{"bad-pin", vP, func(r *R) { r.Pins = map[string]string{"a b": "1"} }, eR},
		{"bad-text", vP, func(r *R) { r.Summary = "a\nb" }, eR},
		{"refused", vR, func(r *R) { r.Outcome, r.State = oRef, stFail }, eC},
		{"canceled", vS, func(r *R) { r.Outcome, r.State = contract.OutcomeCanceled, stOK }, eC},
		{"uncertain", vO, func(r *R) { r.Outcome, r.State = contract.OutcomeUncertain, stFail }, eC},
		{"plan-obs", vP, func(r *R) { r.Observed = mkO(false, false, "") }, eC},
		{"plan-state", vP, func(r *R) { r.State = stOK }, eC},
		{"plan-order", vP, func(r *R) { r.Stages = []S{{ID: "b", DependsOn: []string{"a"}}, {ID: "a"}} }, eR},
		{"plan-res-sort", vP, func(r *R) { r.Stages = []S{{ID: "a", Resources: []string{"b", "a"}}} }, eR},
		{"plan-res-dup", vP, func(r *R) { r.Stages = []S{{ID: "a", Resources: []string{"a", "a"}}} }, eR},
		{"run-empty", vR, func(*R) {}, eC},
		{"run-part", vR, func(r *R) { r.State = stPart }, eR},
		{"obs-nil", vO, func(*R) {}, eR},
		{"obs-both", vO, func(r *R) { r.Observed = mkO(true, true, "") }, eC},
		{"obs-talive", vO, func(r *R) { r.Observed = mkO(true, false, stOK) }, eC},
		{"obs-tchild", vO, func(r *R) { r.Observed = mkO(false, false, stFail) }, eC},
		{"obs-top-talive", vO, func(r *R) { r.State, r.Observed = stOK, mkO(true, false, "") }, eC},
		{"obs-unc-nest", vO, func(r *R) { r.Outcome, r.Observed = contract.OutcomeUncertain, mkO(false, true, stOK) }, eC},
		{"obs-cnt-nest", vO, func(r *R) { r.Contention, r.Observed = cBusy, mkO(false, true, stOK) }, eC},
		{"obs-diff", vO, func(r *R) { r.State, r.Observed = stRun, mkO(false, true, stOK) }, eC},
		{"obs-part", vO, func(r *R) { r.Observed = mkO(false, true, stPart) }, eR},
		{"stop-ok", vS, func(r *R) { r.State = stOK }, eC},
		{"bad-step", vR, func(r *R) { r.State, r.Steps = stOK, []StepResult{{StageID: "a", Verdict: "X"}} }, eR},
		{"bad-unres", vR, func(r *R) { r.State, r.UnresolvedPlans = stPart, []string{" "} }, eR},
	} {
		r := bResp(tc.v)
		tc.f(&r)
		if err := r.ValidateFor(bReq(tc.v)); !errors.Is(err, tc.w) {
			t.Errorf("%s: %v, want %v", tc.n, err, tc.w)
		}
	}
}

func TestDriverHelperProcess(t *testing.T) {
	if os.Getenv("DEPLOY_GUARD_DRIVER_HELPER") != "1" {
		return
	}
	if os.Getenv("DEPLOY_GUARD_HELPER_MODE") == "hold-pipe" {
		// Hold stdout much longer than any late exit of the parent on a slow
		// runner, or the pipe closes before WaitDelay ends and Run returns nil.
		// go test does not wait for this process, so it can end by itself.
		time.Sleep(10 * time.Second)
		os.Exit(0)
	}
	verb := Verb(os.Args[len(os.Args)-1])
	in, err := io.ReadAll(os.Stdin)
	if err != nil {
		os.Exit(90)
	}
	req, err := DecodeRequest(in)
	if err != nil || req.Verb != verb {
		os.Exit(91)
	}
	r := Response{Protocol: ProtocolVersion, Verb: verb, RequestID: req.RequestID, Outcome: contract.OutcomeOK}
	code := 0
	switch os.Getenv("DEPLOY_GUARD_HELPER_MODE") {
	case "plan":
		r.Stages, r.Resources = []StageSpec{{ID: "prep"}, {ID: "apply", DependsOn: []string{"prep"}}}, []string{"a", "b"}
	case "run-ok":
		r.State = stOK
	case "run-partial":
		r.State, r.UnresolvedPlans = stPart, []string{"p2"}
	case "run-refused":
		r.Outcome, r.State, code = oRef, stRef, 2
		r.Contention, r.ContentionOwner = contract.ContentionForeignMarkerHeld, "other"
		_, _ = os.Stderr.WriteString("foreign lock")
	case "run-failed":
		r.State, code = stFail, 1
	case "obs-live":
		r.State, r.Observed = stRun, &ObserveStatus{Alive: true, State: stRun}
	case "obs-term":
		r.State, r.Observed = stOK, &ObserveStatus{ChildrenExited: true, State: stOK}
	case "stop":
		r.State = stCan
	case "contradiction":
		r.State, code = stOK, 1
	case "obs-contradiction":
		r.Observed, code = &ObserveStatus{ChildrenExited: true, State: stOK}, 1
	case "wait-delay":
		exe, err := os.Executable()
		if err != nil {
			os.Exit(93)
		}
		child := exec.Command(exe, "-test.run=^TestDriverHelperProcess$")
		child.Env = append(os.Environ(), "DEPLOY_GUARD_DRIVER_HELPER=1", "DEPLOY_GUARD_HELPER_MODE=hold-pipe")
		child.Stdout = os.Stdout
		if err := child.Start(); err != nil {
			os.Exit(94)
		}
		r.State = stFail
	case "bad-json":
		_, _ = os.Stdout.WriteString("{bad")
		_, _ = os.Stderr.WriteString("broken")
		os.Exit(0)
	case "empty":
		os.Exit(0)
	case "oversize":
		_, _ = os.Stdout.Write(bytes.Repeat([]byte("x"), 513))
		os.Exit(0)
	case "sleep":
		time.Sleep(5 * time.Second)
		os.Exit(0)
	case "check-env":
		if os.Getenv("DEPLOY_GUARD_SECRET_DSN") != "" || os.Getenv("DEPLOY_GUARD_FORGE_TOKEN") != "" || os.Getenv("HTTPS_PROXY") != "" {
			_, _ = os.Stderr.WriteString("leaked daemon env")
			os.Exit(77)
		}
		r.State = stOK
	default:
		os.Exit(99)
	}
	b, err := MarshalResponse(r)
	if err != nil {
		os.Exit(92)
	}
	_, _ = os.Stdout.Write(append(b, '\n'))
	os.Exit(code)
}

func TestPlanStagesPresenceValidation(t *testing.T) {
	req := Request{Protocol: ProtocolVersion, Verb: VerbPlan, RequestID: "req-plan", Operation: "deploy"}
	for _, tc := range []struct {
		name    string
		payload string
		wantErr bool
	}{
		{
			name:    "absent stages rejected",
			payload: `{"protocol":"deploy-guard-driver.v1","verb":"plan","request_id":"req-plan","outcome":"ok"}`,
			wantErr: true,
		},
		{
			name:    "null stages rejected",
			payload: `{"protocol":"deploy-guard-driver.v1","verb":"plan","request_id":"req-plan","outcome":"ok","stages":null}`,
			wantErr: true,
		},
		{
			name:    "explicit empty stages accepted",
			payload: `{"protocol":"deploy-guard-driver.v1","verb":"plan","request_id":"req-plan","outcome":"ok","stages":[]}`,
			wantErr: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := DecodeResponse([]byte(tc.payload))
			if err != nil {
				t.Fatalf("DecodeResponse: %v", err)
			}
			err = resp.ValidateFor(req)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ValidateFor err = %v, wantErr=%t", err, tc.wantErr)
			}
		})
	}
}

func TestExecDriver(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	mk := func(mode string, maxOut int) *ExecDriver {
		return &ExecDriver{
			Command: exe, Args: []string{"-test.run=^TestDriverHelperProcess$"},
			Env:            append(os.Environ(), "DEPLOY_GUARD_DRIVER_HELPER=1", "DEPLOY_GUARD_HELPER_MODE="+mode),
			MaxOutputBytes: maxOut, WaitDelay: 500 * time.Millisecond,
		}
	}
	ctx, rq := context.Background(), bReq(vR)
	for _, tc := range []struct {
		m  string
		fn func(*ExecDriver, context.Context, Q) (R, error)
		r  Q
		st contract.RequestState
	}{
		{"plan", (*ExecDriver).Plan, Q{RequestID: "req-1", Operation: "deploy"}, ""},
		{"run-ok", (*ExecDriver).Run, rq, stOK},
		{"run-partial", (*ExecDriver).Run, rq, stPart},
		{"run-refused", (*ExecDriver).Run, rq, stRef},
		{"run-failed", (*ExecDriver).Run, rq, stFail},
		{"obs-live", (*ExecDriver).Observe, bReq(vO), stRun},
		{"obs-term", (*ExecDriver).Observe, bReq(vO), stOK},
		{"stop", (*ExecDriver).Stop, bReq(vS), stCan},
	} {
		if resp, err := tc.fn(mk(tc.m, 0), ctx, tc.r); err != nil || resp.State != tc.st {
			t.Fatalf("%s: (%+v, %v)", tc.m, resp, err)
		}
	}
	var execErr *ExecError
	for _, cmd := range []string{"", "sh", "./driver"} {
		if _, err := (&ExecDriver{Command: cmd}).Run(ctx, rq); !errors.Is(err, eReq) || errors.As(err, &execErr) {
			t.Fatalf("cmd %q: %v, want non-ExecError ErrInvalidRequest", cmd, err)
		}
	}
	for _, tc := range []struct {
		m      string
		maxOut int
		w      error
		stderr string
	}{
		{"contradiction", 0, eC, ""},
		{"bad-json", 0, eR, "broken"},
		{"empty", 0, eR, ""},
		{"oversize", 512, eBig, ""},
	} {
		if _, err := mk(tc.m, tc.maxOut).Run(ctx, rq); !errors.Is(err, tc.w) || !errors.As(err, &execErr) || execErr.Stderr != tc.stderr {
			t.Fatalf("%s: %v", tc.m, err)
		}
	}
	if _, err := mk("obs-contradiction", 0).Observe(ctx, bReq(vO)); !errors.Is(err, eC) || !errors.As(err, &execErr) {
		t.Fatalf("obs-contradiction: %v", err)
	}
	wdDrv := mk("wait-delay", 0)
	wdDrv.WaitDelay = 150 * time.Millisecond
	if _, err := wdDrv.Run(ctx, rq); !errors.Is(err, exec.ErrWaitDelay) || !errors.As(err, &execErr) {
		t.Fatalf("wait-delay: %v, want *ExecError wrapping exec.ErrWaitDelay", err)
	}
	tctx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	if _, err := mk("sleep", 0).Run(tctx, rq); !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &execErr) {
		t.Fatalf("timeout: %v", err)
	}

	// Nil ExecDriver.Env must never inherit parent secrets or unapproved proxy vars.
	t.Setenv("DEPLOY_GUARD_SECRET_DSN", "postgres://secret")
	t.Setenv("DEPLOY_GUARD_FORGE_TOKEN", "tok-secret")
	t.Setenv("HTTPS_PROXY", "http://proxy.example.test:8080")
	// BuildEnv strips secrets even when ProxyEnvVars are explicitly opted in.
	built := BuildEnv(os.Environ(), ProxyEnvVars, map[string]string{"DEPLOY_GUARD_DRIVER_HELPER": "1", "DEPLOY_GUARD_HELPER_MODE": "check-env"})
	joined := "\n" + strings.Join(built, "\n") + "\n"
	if strings.Contains(joined, "DEPLOY_GUARD_SECRET_DSN=") || strings.Contains(joined, "DEPLOY_GUARD_FORGE_TOKEN=") {
		t.Fatalf("BuildEnv leaked daemon secret: %v", built)
	}
	if !strings.Contains(joined, "\nHTTPS_PROXY=http://proxy.example.test:8080\n") {
		t.Fatalf("BuildEnv dropped opted-in HTTPS_PROXY: %v", built)
	}
	nilEnv := BuildEnv(os.Environ(), nil, nil)
	nilJoined := "\n" + strings.Join(nilEnv, "\n") + "\n"
	if strings.Contains(nilJoined, "DEPLOY_GUARD_SECRET_DSN=") || strings.Contains(nilJoined, "HTTPS_PROXY=") {
		t.Fatalf("default BuildEnv leaked secret or proxy var: %v", nilEnv)
	}
	// Exercise ExecDriver with d.Env == nil directly via sh (when available).
	if shBin, err := exec.LookPath("sh"); err == nil {
		drv := &ExecDriver{
			Command: shBin,
			Args:    []string{"-c", `test -z "${DEPLOY_GUARD_SECRET_DSN:-}" && test -z "${DEPLOY_GUARD_FORGE_TOKEN:-}" && test -z "${HTTPS_PROXY:-}" && cat >/dev/null && printf '{"protocol":"deploy-guard-driver.v1","verb":"run","request_id":"req-1","outcome":"ok","state":"succeeded"}\n'`},
		}
		if resp, err := drv.Run(ctx, rq); err != nil || resp.State != stOK {
			t.Fatalf("nil ExecDriver.Env leaked daemon env: (%+v, %v)", resp, err)
		}
	}
}
