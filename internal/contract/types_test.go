package contract_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

var allStates = []contract.RequestState{
	contract.StateWaitingApproval,
	contract.StateQueued,
	contract.StateRunning,
	contract.StateSucceeded,
	contract.StatePartial,
	contract.StateFailed,
	contract.StateUncertain,
	contract.StateCanceled,
	contract.StateSuperseded,
	contract.StateRefused,
	contract.StateExpired,
}

func TestEnumValidityAndPriority(t *testing.T) {
	for _, o := range []contract.Outcome{
		contract.OutcomeOK, contract.OutcomeInvalidRequest,
		contract.OutcomeRefused, contract.OutcomeCanceled, contract.OutcomeUncertain,
	} {
		if !o.Valid() {
			t.Errorf("Outcome(%q).Valid() = false", o)
		}
	}
	if contract.Outcome("bogus").Valid() || contract.Outcome("").Valid() {
		t.Error("invalid Outcome reported valid")
	}

	for _, v := range []contract.Verdict{
		contract.VerdictPass, contract.VerdictFail,
		contract.VerdictNotRun, contract.VerdictUnavailable,
	} {
		if !v.Valid() {
			t.Errorf("Verdict(%q).Valid() = false", v)
		}
	}
	if contract.Verdict("pass").Valid() || contract.Verdict("").Valid() {
		t.Error("invalid Verdict reported valid")
	}

	for _, c := range []contract.ContentionCode{
		contract.ContentionBusyRetryable, contract.ContentionForeignMarkerHeld,
	} {
		if !c.Valid() {
			t.Errorf("ContentionCode(%q).Valid() = false", c)
		}
	}
	if contract.ContentionCode("BUSY").Valid() {
		t.Error("invalid ContentionCode reported valid")
	}

	wantPrio := map[contract.RequestClass]int{
		contract.ClassOperator: 0,
		contract.ClassDeploy:   1,
		contract.ClassConverge: 2,
		contract.ClassCheck:    3,
	}
	for cls, want := range wantPrio {
		if !cls.Valid() {
			t.Errorf("RequestClass(%q).Valid() = false", cls)
		}
		got, err := cls.Priority()
		if err != nil || got != want {
			t.Errorf("RequestClass(%q).Priority() = (%d, %v), want (%d, nil)", cls, got, err, want)
		}
	}
	if contract.RequestClass("unknown").Valid() {
		t.Error("invalid RequestClass reported valid")
	}
	if _, err := contract.RequestClass("unknown").Priority(); !errors.Is(err, contract.ErrInvalidClass) {
		t.Errorf("Priority error = %v, want ErrInvalidClass", err)
	}
}

func TestStatePredicates(t *testing.T) {
	terminal := map[contract.RequestState]bool{
		contract.StateSucceeded:  true,
		contract.StatePartial:    true,
		contract.StateFailed:     true,
		contract.StateCanceled:   true,
		contract.StateSuperseded: true,
		contract.StateRefused:    true,
		contract.StateExpired:    true,
	}
	holders := map[contract.RequestState]bool{
		contract.StateRunning:   true,
		contract.StateUncertain: true,
	}
	for _, s := range allStates {
		if !s.Valid() {
			t.Errorf("state %q reported invalid", s)
		}
		if got := s.IsTerminal(); got != terminal[s] {
			t.Errorf("%q.IsTerminal() = %v, want %v", s, got, terminal[s])
		}
		if got := s.HoldsReservations(); got != holders[s] {
			t.Errorf("%q.HoldsReservations() = %v, want %v", s, got, holders[s])
		}
	}
	if contract.RequestState("mystery").Valid() || contract.RequestState("").Valid() {
		t.Error("invalid state reported valid")
	}
}

func TestValidateTransitionMatrix(t *testing.T) {
	allowedBase := map[contract.RequestState]map[contract.RequestState]bool{
		contract.StateWaitingApproval: {
			contract.StateQueued:   true,
			contract.StateCanceled: true,
			contract.StateRefused:  true,
			contract.StateExpired:  true,
		},
		contract.StateQueued: {
			contract.StateRunning:    true,
			contract.StateCanceled:   true,
			contract.StateSuperseded: true,
			contract.StateRefused:    true,
		},
		contract.StateRunning: {
			contract.StateSucceeded: true,
			contract.StatePartial:   true,
			contract.StateFailed:    true,
			contract.StateUncertain: true,
		},
	}

	optCases := []struct {
		name string
		opts contract.TransitionOptions
	}{
		{"default", contract.TransitionOptions{}},
		{"no_change_started", contract.TransitionOptions{NoChangeStarted: true}},
		{"via_reconcile", contract.TransitionOptions{ViaReconcile: true}},
		{"both", contract.TransitionOptions{NoChangeStarted: true, ViaReconcile: true}},
	}

	for _, tc := range optCases {
		for _, from := range allStates {
			for _, to := range allStates {
				want := allowedBase[from][to]
				if from == contract.StateRunning && to == contract.StateQueued && tc.opts.NoChangeStarted {
					want = true
				}
				if from == contract.StateUncertain && tc.opts.ViaReconcile &&
					(to == contract.StateSucceeded || to == contract.StatePartial || to == contract.StateFailed) {
					want = true
				}
				err := contract.ValidateTransition(from, to, tc.opts)
				if want && err != nil {
					t.Errorf("[%s] %s -> %s unexpected error: %v", tc.name, from, to, err)
				}
				if !want && !errors.Is(err, contract.ErrInvalidTransition) {
					t.Errorf("[%s] %s -> %s error = %v, want ErrInvalidTransition", tc.name, from, to, err)
				}
			}
		}
	}

	if err := contract.ValidateTransition("bad", contract.StateQueued, contract.TransitionOptions{}); !errors.Is(err, contract.ErrInvalidState) {
		t.Errorf("invalid from error = %v, want ErrInvalidState", err)
	}
	if err := contract.ValidateTransition(contract.StateQueued, "bad", contract.TransitionOptions{}); !errors.Is(err, contract.ErrInvalidState) {
		t.Errorf("invalid to error = %v, want ErrInvalidState", err)
	}
}

func TestControllerVenvResource(t *testing.T) {
	got, err := contract.ControllerVenvResource("node-01.example.test")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := contract.ControllerVenvPrefix + "node-01.example.test"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}

	badHosts := []string{
		"",
		"host with space",
		"host\t01",
		"host\n01",
		"host:8080",
		"café.example.test",
		strings.Repeat("a", 201),
	}
	for _, host := range badHosts {
		if _, err := contract.ControllerVenvResource(host); !errors.Is(err, contract.ErrInvalidResource) {
			t.Errorf("ControllerVenvResource(%q) error = %v, want ErrInvalidResource", host, err)
		}
	}
}

func TestCanonicalResources(t *testing.T) {
	if _, err := contract.CanonicalResources(); !errors.Is(err, contract.ErrEmptyResources) {
		t.Fatalf("empty error = %v, want ErrEmptyResources", err)
	}

	input := []string{"svc:web", "host:a", "svc:web", "host:b", "host:a"}
	got, err := contract.CanonicalResources(input...)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"host:a", "host:b", "svc:web"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if cap(got) != len(got) {
		t.Errorf("cap(got) = %d, want %d", cap(got), len(got))
	}
	if input[0] != "svc:web" || input[1] != "host:a" {
		t.Errorf("input slice was mutated: %v", input)
	}
	got[0] = "mutated"
	if input[1] == "mutated" {
		t.Error("output shares backing array with input")
	}

	bad := []string{
		"",
		" lead",
		"trail ",
		"ctrl\x00char",
		"line\nbreak",
		strings.Repeat("r", 257),
	}
	for _, r := range bad {
		if _, err := contract.CanonicalResources(r); !errors.Is(err, contract.ErrInvalidResource) {
			t.Errorf("CanonicalResources(%q) error = %v, want ErrInvalidResource", r, err)
		}
	}
}
