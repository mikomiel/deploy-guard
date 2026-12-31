package wal_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

var testTS = time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

func mkEv(seq uint64, kind wal.EventKind, id string) wal.Event {
	return wal.Event{Seq: seq, Time: testTS, Kind: kind, RequestID: id}
}

func mkRes(seq uint64, id string, res ...string) wal.Event {
	e := mkEv(seq, wal.EventReserve, id)
	e.Resources = res
	return e
}

func mkUnc(seq uint64, id, reason string, res ...string) wal.Event {
	e := mkEv(seq, wal.EventUncertain, id)
	e.State, e.Reason, e.Resources = contract.StateUncertain, reason, res
	return e
}

func mkTerm(seq uint64, id string, st contract.RequestState, out contract.Outcome, reason string, plans ...string) wal.Event {
	e := mkEv(seq, wal.EventTerminal, id)
	e.State, e.Outcome, e.Reason, e.UnresolvedPlans = st, out, reason, plans
	return e
}

func mkOver(seq uint64, id string, out contract.Outcome, reason string) wal.Event {
	e := mkEv(seq, wal.EventOverride, id)
	e.State, e.Outcome, e.Reason = contract.StateFailed, out, reason
	return e
}

func mkDB(id string, st contract.RequestState, res ...string) wal.DBSnapshot {
	return wal.DBSnapshot{RequestID: id, State: st, Resources: res}
}

func mkUncAct(id, reason string, res ...string) wal.ReconcileAction {
	if res == nil {
		res = []string{}
	}
	return wal.ReconcileAction{RequestID: id, Kind: wal.ActionMarkUncertain, TargetState: contract.StateUncertain, Outcome: contract.OutcomeUncertain, Resources: res, Reason: reason}
}

func mkTermAct(id string, st contract.RequestState, out contract.Outcome, reason string, plans ...string) wal.ReconcileAction {
	if plans == nil {
		plans = []string{}
	}
	return wal.ReconcileAction{RequestID: id, Kind: wal.ActionAdoptTerminal, TargetState: st, Outcome: out, Resources: []string{}, Reason: reason, UnresolvedPlans: plans}
}

func TestPlanReconciliation(t *testing.T) {
	live1 := map[string]bool{"req-1": true}
	rel := func(id string) wal.ReconcileAction {
		return wal.ReconcileAction{RequestID: id, Kind: wal.ActionReleaseUnstartedClaim, TargetState: contract.StateQueued, Resources: []string{}}
	}
	reattach := func(id string, res ...string) wal.ReconcileAction {
		return wal.ReconcileAction{RequestID: id, Kind: wal.ActionReattachRunning, TargetState: contract.StateRunning, Resources: res}
	}

	cases := []struct {
		name   string
		events []wal.Event
		db     []wal.DBSnapshot
		live   map[string]bool
		want   []wal.ReconcileAction
	}{
		{"lost_start_dead_marks_uncertain", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:a", "svc:x"), mkEv(3, wal.EventStart, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateQueued)}, nil, []wal.ReconcileAction{mkUncAct("req-1", "", "host:a", "svc:x")}},
		{"lost_start_live_reattaches", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:a"), mkEv(3, wal.EventStart, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateQueued)}, live1, []wal.ReconcileAction{reattach("req-1", "host:a")}},
		{"pre_start_releases_unreserved_claim", []wal.Event{mkEv(1, wal.EventClaim, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateRunning)}, nil, []wal.ReconcileAction{rel("req-1")}},
		{"pre_start_reserve_queued_db_uncertain", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:a")}, []wal.DBSnapshot{mkDB("req-1", contract.StateQueued)}, nil, []wal.ReconcileAction{mkUncAct("req-1", "pre-start reservation requires reconciliation", "host:a")}},
		{"pre_start_reserve_running_db_merges", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:b")}, []wal.DBSnapshot{mkDB("req-1", contract.StateRunning, "host:a")}, nil, []wal.ReconcileAction{mkUncAct("req-1", "pre-start reservation requires reconciliation", "host:a", "host:b")}},
		{"repeated_reserve_merges", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:a"), mkRes(3, "req-1", "host:b"), mkEv(4, wal.EventStart, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateQueued)}, live1, []wal.ReconcileAction{reattach("req-1", "host:a", "host:b")}},
		{"live_without_start_fails_closed", []wal.Event{mkRes(1, "req-1", "host:a")}, []wal.DBSnapshot{mkDB("req-1", contract.StateQueued)}, live1, []wal.ReconcileAction{mkUncAct("req-1", "live scope observed without start event", "host:a")}},
		{"lost_partial_keeps_unresolved_plans", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkEv(2, wal.EventStart, "req-1"), mkTerm(3, "req-1", contract.StatePartial, contract.OutcomeOK, "step 2", "plan-b", "plan-a")}, []wal.DBSnapshot{mkDB("req-1", contract.StateRunning, "host:a")}, nil, []wal.ReconcileAction{mkTermAct("req-1", contract.StatePartial, contract.OutcomeOK, "step 2", "plan-b", "plan-a")}},
		{"override_beats_running_db", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkEv(2, wal.EventStart, "req-1"), mkOver(3, "req-1", contract.OutcomeCanceled, "abort")}, []wal.DBSnapshot{mkDB("req-1", contract.StateRunning, "host:a")}, nil, []wal.ReconcileAction{mkTermAct("req-1", contract.StateFailed, contract.OutcomeCanceled, "abort")}},
		{"started_dead_uncertain_noop", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:a"), mkEv(3, wal.EventStart, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateUncertain, "host:a")}, nil, []wal.ReconcileAction{}},
		{"pre_start_live_uncertain_noop", []wal.Event{mkRes(1, "req-1", "host:a")}, []wal.DBSnapshot{mkDB("req-1", contract.StateUncertain, "host:a")}, live1, []wal.ReconcileAction{}},
		{"pre_start_dead_uncertain_noop", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:a")}, []wal.DBSnapshot{mkDB("req-1", contract.StateUncertain, "host:a")}, nil, []wal.ReconcileAction{}},
		{"pre_start_dead_uncertain_merges", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:b")}, []wal.DBSnapshot{mkDB("req-1", contract.StateUncertain, "host:a")}, nil, []wal.ReconcileAction{mkUncAct("req-1", "wal claim cannot release uncertain db row", "host:a", "host:b")}},
		{"orphan_live_without_wal", nil, nil, map[string]bool{"req-orphan": true}, []wal.ReconcileAction{mkUncAct("req-orphan", "live scope observed without wal record")}},
		{"db_only_running_without_wal", nil, []wal.DBSnapshot{mkDB("req-db", contract.StateRunning, "host:a")}, nil, []wal.ReconcileAction{mkUncAct("req-db", "db row running without wal record", "host:a")}},
		{"db_only_uncertain_noop", nil, []wal.DBSnapshot{mkDB("req-db", contract.StateUncertain, "host:a")}, nil, []wal.ReconcileAction{}},
		{"db_only_queued_reserved_uncertain", nil, []wal.DBSnapshot{mkDB("req-db", contract.StateQueued, "host:a")}, nil, []wal.ReconcileAction{mkUncAct("req-db", "db row holds reservations without wal record", "host:a")}},
		{"db_only_idle_rows_noop", nil, []wal.DBSnapshot{mkDB("req-q", contract.StateQueued), mkDB("req-s", contract.StateSucceeded)}, nil, []wal.ReconcileAction{}},
		{"started_live_db_uncertain_noop", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:a"), mkEv(3, wal.EventStart, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateUncertain, "host:a")}, live1, []wal.ReconcileAction{}},
		{"started_live_db_uncertain_merges", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:b"), mkEv(3, wal.EventStart, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateUncertain, "host:a")}, live1, []wal.ReconcileAction{mkUncAct("req-1", "live scope observed for uncertain db row", "host:a", "host:b")}},
		{"terminal_from_uncertain_allowed", []wal.Event{mkTerm(1, "req-s", contract.StateSucceeded, contract.OutcomeOK, ""), mkTerm(2, "req-p", contract.StatePartial, contract.OutcomeOK, ""), mkTerm(3, "req-f", contract.StateFailed, contract.OutcomeRefused, "")}, []wal.DBSnapshot{mkDB("req-s", contract.StateUncertain, "host:a"), mkDB("req-p", contract.StateUncertain, "host:b"), mkDB("req-f", contract.StateUncertain, "host:c")}, nil, []wal.ReconcileAction{mkTermAct("req-f", contract.StateFailed, contract.OutcomeRefused, ""), mkTermAct("req-p", contract.StatePartial, contract.OutcomeOK, ""), mkTermAct("req-s", contract.StateSucceeded, contract.OutcomeOK, "")}},
		{"explicit_uncertain_keeps_db_res_noop", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:b"), mkUnc(3, "req-1", "")}, []wal.DBSnapshot{mkDB("req-1", contract.StateUncertain, "host:a", "host:b")}, nil, []wal.ReconcileAction{}},
		{"explicit_uncertain_keeps_db_res_running", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:b"), mkUnc(3, "req-1", "timeout")}, []wal.DBSnapshot{mkDB("req-1", contract.StateRunning, "host:a", "host:b")}, nil, []wal.ReconcileAction{mkUncAct("req-1", "timeout", "host:a", "host:b")}},
		{"started_live_reattach_keeps_db_res", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:b"), mkEv(3, wal.EventStart, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateQueued, "host:a", "host:b")}, live1, []wal.ReconcileAction{reattach("req-1", "host:a", "host:b")}},
		{"started_dead_uncertain_keeps_db_res", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:b"), mkEv(3, wal.EventStart, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateRunning, "host:a", "host:b")}, nil, []wal.ReconcileAction{mkUncAct("req-1", "", "host:a", "host:b")}},
		{"reserve_then_uncertain_merges_wal_res", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkRes(2, "req-1", "host:a"), mkUnc(3, "req-1", "", "host:b")}, []wal.DBSnapshot{mkDB("req-1", contract.StateRunning, "host:a")}, nil, []wal.ReconcileAction{mkUncAct("req-1", "", "host:a", "host:b")}},
		{"consistent_db_empty_non_nil", []wal.Event{mkEv(1, wal.EventClaim, "req-t"), mkEv(2, wal.EventStart, "req-t"), mkTerm(3, "req-t", contract.StateSucceeded, contract.OutcomeOK, ""), mkEv(4, wal.EventClaim, "req-u"), mkRes(5, "req-u", "host:a"), mkUnc(6, "req-u", ""), mkEv(7, wal.EventClaim, "req-r"), mkRes(8, "req-r", "host:b"), mkEv(9, wal.EventStart, "req-r"), mkEv(10, wal.EventClaim, "req-q")}, []wal.DBSnapshot{mkDB("req-t", contract.StateSucceeded), mkDB("req-u", contract.StateUncertain, "host:a"), mkDB("req-r", contract.StateRunning, "host:b"), mkDB("req-q", contract.StateQueued)}, map[string]bool{"req-r": true}, []wal.ReconcileAction{}},
		{"deterministic_sort_order", []wal.Event{mkEv(1, wal.EventClaim, "req-z"), mkEv(2, wal.EventClaim, "req-a"), mkEv(3, wal.EventClaim, "req-m")}, nil, nil, []wal.ReconcileAction{rel("req-a"), rel("req-m"), rel("req-z")}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := wal.PlanReconciliation(tc.events, tc.db, tc.live)
			if err != nil {
				t.Fatalf("PlanReconciliation: %v", err)
			}
			if got == nil || len(got) != len(tc.want) {
				t.Fatalf("got %#v, want %#v", got, tc.want)
			}
			for i, w := range tc.want {
				g := got[i]
				if g.RequestID != w.RequestID || g.Kind != w.Kind || g.TargetState != w.TargetState ||
					g.Outcome != w.Outcome || g.Reason != w.Reason ||
					g.Resources == nil || !slices.Equal(g.Resources, w.Resources) ||
					(g.Kind == wal.ActionAdoptTerminal && g.UnresolvedPlans == nil) ||
					!slices.Equal(g.UnresolvedPlans, w.UnresolvedPlans) {
					t.Errorf("action[%d] = %+v, want %+v", i, g, w)
				}
			}
		})
	}
}

func TestPlanReconciliationErrors(t *testing.T) {
	cases := []struct {
		name    string
		events  []wal.Event
		db      []wal.DBSnapshot
		live    map[string]bool
		wantErr error
	}{
		{"duplicate_db_snapshot", nil, []wal.DBSnapshot{mkDB("req-1", contract.StateQueued), mkDB("req-1", contract.StateRunning)}, nil, wal.ErrInvalidEvent},
		{"start_without_claim", []wal.Event{mkEv(1, wal.EventStart, "req-1")}, nil, nil, wal.ErrInvalidEvent},
		{"event_after_terminal", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkTerm(2, "req-1", contract.StateSucceeded, contract.OutcomeOK, ""), mkEv(3, wal.EventStart, "req-1")}, nil, nil, wal.ErrInvalidEvent},
		{"multiple_terminals", []wal.Event{mkTerm(1, "req-1", contract.StateFailed, contract.OutcomeRefused, ""), mkTerm(2, "req-1", contract.StateSucceeded, contract.OutcomeOK, "")}, nil, nil, wal.ErrInvalidEvent},
		{"event_after_override", []wal.Event{mkOver(1, "req-1", contract.OutcomeRefused, "abort"), mkUnc(2, "req-1", "")}, nil, nil, wal.ErrInvalidEvent},
		{"non_monotonic_sequence", []wal.Event{mkEv(2, wal.EventClaim, "req-1"), mkEv(1, wal.EventClaim, "req-2")}, nil, nil, wal.ErrSequenceMismatch},
		{"invalid_db_state", nil, []wal.DBSnapshot{mkDB("req-1", "invalid")}, nil, contract.ErrInvalidState},
		{"invalid_live_scope_id", nil, nil, map[string]bool{"bad id": true}, wal.ErrInvalidEvent},
		{"terminal_canceled_from_uncertain", []wal.Event{mkTerm(1, "req-1", contract.StateCanceled, contract.OutcomeCanceled, "")}, []wal.DBSnapshot{mkDB("req-1", contract.StateUncertain, "host:a")}, nil, contract.ErrInvalidTransition},
		{"terminal_expired_from_uncertain", []wal.Event{mkTerm(1, "req-1", contract.StateExpired, contract.OutcomeCanceled, "")}, []wal.DBSnapshot{mkDB("req-1", contract.StateUncertain, "host:a")}, nil, contract.ErrInvalidTransition},
		{"terminal_canceled_after_wal_uncertain", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkEv(2, wal.EventStart, "req-1"), mkUnc(3, "req-1", ""), mkTerm(4, "req-1", contract.StateCanceled, contract.OutcomeCanceled, "")}, []wal.DBSnapshot{mkDB("req-1", contract.StateRunning, "host:a")}, nil, contract.ErrInvalidTransition},
		{"claim_against_terminal_db", []wal.Event{mkEv(1, wal.EventClaim, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateSucceeded)}, nil, contract.ErrInvalidTransition},
		{"start_against_terminal_db", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkEv(2, wal.EventStart, "req-1")}, []wal.DBSnapshot{mkDB("req-1", contract.StateSucceeded)}, nil, contract.ErrInvalidTransition},
		{"uncertain_against_terminal_db", []wal.Event{mkEv(1, wal.EventClaim, "req-1"), mkEv(2, wal.EventStart, "req-1"), mkUnc(3, "req-1", "")}, []wal.DBSnapshot{mkDB("req-1", contract.StateSucceeded)}, nil, contract.ErrInvalidTransition},
		{"db_only_terminal_with_live_scope", nil, []wal.DBSnapshot{mkDB("req-1", contract.StateSucceeded)}, map[string]bool{"req-1": true}, contract.ErrInvalidTransition},
		{"db_only_terminal_with_stray_resource", nil, []wal.DBSnapshot{mkDB("req-1", contract.StateSucceeded, "host:a")}, nil, contract.ErrInvalidTransition},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := wal.PlanReconciliation(tc.events, tc.db, tc.live); !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}
