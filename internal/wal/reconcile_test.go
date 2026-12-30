package wal_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func TestPlanReconciliation(t *testing.T) {
	ts := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	ev := func(seq uint64, kind wal.EventKind, id string, mod func(*wal.Event)) wal.Event {
		e := wal.Event{Seq: seq, Time: ts, Kind: kind, RequestID: id}
		if mod != nil {
			mod(&e)
		}
		return e
	}

	cases := []struct {
		name   string
		events []wal.Event
		db     []wal.DBSnapshot
		live   map[string]bool
		want   []wal.ReconcileAction
	}{
		{
			name: "lost_start_scope_dead_marks_uncertain",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a", "svc:x"} }),
				ev(3, wal.EventStart, "req-1", nil),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateQueued}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a", "svc:x"},
			}},
		},
		{
			name: "lost_start_scope_live_reattaches_running",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
				ev(3, wal.EventStart, "req-1", nil),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateQueued}},
			live: map[string]bool{"req-1": true},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionReattachRunning,
				TargetState: contract.StateRunning,
				Resources:   []string{"host:a"},
			}},
		},
		{
			name: "pre_start_crash_releases_unreserved_claim",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateRunning}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionReleaseUnstartedClaim,
				TargetState: contract.StateQueued,
				Resources:   []string{},
			}},
		},
		{
			name: "pre_start_reserve_with_queued_db_marks_uncertain",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateQueued}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a"},
				Reason:      "pre-start reservation requires reconciliation",
			}},
		},
		{
			name: "pre_start_reserve_with_running_db_preserves_resources",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:b"} }),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateRunning, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a", "host:b"},
				Reason:      "pre-start reservation requires reconciliation",
			}},
		},
		{
			name: "repeated_reserve_merges_wal_resources",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
				ev(3, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:b"} }),
				ev(4, wal.EventStart, "req-1", nil),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateQueued}},
			live: map[string]bool{"req-1": true},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionReattachRunning,
				TargetState: contract.StateRunning,
				Resources:   []string{"host:a", "host:b"},
			}},
		},
		{
			name: "live_scope_without_start_fails_closed",
			events: []wal.Event{
				ev(1, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateQueued}},
			live: map[string]bool{"req-1": true},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a"},
				Reason:      "live scope observed without start event",
			}},
		},
		{
			name: "lost_partial_terminal_preserves_unresolved_plans",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventStart, "req-1", nil),
				ev(3, wal.EventTerminal, "req-1", func(e *wal.Event) {
					e.State = contract.StatePartial
					e.Outcome = contract.OutcomeOK
					e.Reason = "step 2 failed"
					e.UnresolvedPlans = []string{"plan-b", "plan-a"}
				}),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateRunning, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{{
				RequestID:       "req-1",
				Kind:            wal.ActionAdoptTerminal,
				TargetState:     contract.StatePartial,
				Outcome:         contract.OutcomeOK,
				Resources:       []string{},
				Reason:          "step 2 failed",
				UnresolvedPlans: []string{"plan-b", "plan-a"},
			}},
		},
		{
			name: "override_beats_running_db",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventStart, "req-1", nil),
				ev(3, wal.EventOverride, "req-1", func(e *wal.Event) {
					e.State = contract.StateFailed
					e.Outcome = contract.OutcomeCanceled
					e.Reason = "manual abort"
				}),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateRunning, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{{
				RequestID:       "req-1",
				Kind:            wal.ActionAdoptTerminal,
				TargetState:     contract.StateFailed,
				Outcome:         contract.OutcomeCanceled,
				Resources:       []string{},
				Reason:          "manual abort",
				UnresolvedPlans: []string{},
			}},
		},
		{
			name: "started_dead_already_uncertain_noop",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
				ev(3, wal.EventStart, "req-1", nil),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{},
		},
		{
			name: "pre_start_live_already_uncertain_noop",
			events: []wal.Event{
				ev(1, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"host:a"}}},
			live: map[string]bool{"req-1": true},
			want: []wal.ReconcileAction{},
		},
		{
			name: "pre_start_dead_uncertain_same_resources_noop",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{},
		},
		{
			name: "pre_start_dead_uncertain_merges_new_wal_resource",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:b"} }),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a", "host:b"},
				Reason:      "wal claim cannot release uncertain db row",
			}},
		},
		{
			name: "live_scope_without_wal_record_marks_uncertain",
			live: map[string]bool{"req-orphan": true},
			want: []wal.ReconcileAction{{
				RequestID:   "req-orphan",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{},
				Reason:      "live scope observed without wal record",
			}},
		},
		{
			name: "db_only_running_without_wal_record_marks_uncertain",
			db:   []wal.DBSnapshot{{RequestID: "req-db", State: contract.StateRunning, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-db",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a"},
				Reason:      "db row running without wal record",
			}},
		},
		{
			name: "db_only_uncertain_without_wal_record_noop",
			db:   []wal.DBSnapshot{{RequestID: "req-db", State: contract.StateUncertain, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{},
		},
		{
			name: "db_only_queued_with_reservation_marks_uncertain",
			db:   []wal.DBSnapshot{{RequestID: "req-db", State: contract.StateQueued, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-db",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a"},
				Reason:      "db row holds reservations without wal record",
			}},
		},
		{
			name: "db_only_idle_rows_noop",
			db: []wal.DBSnapshot{
				{RequestID: "req-q", State: contract.StateQueued},
				{RequestID: "req-s", State: contract.StateSucceeded},
			},
			want: []wal.ReconcileAction{},
		},
		{
			name: "started_live_db_uncertain_same_resources_noop",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
				ev(3, wal.EventStart, "req-1", nil),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"host:a"}}},
			live: map[string]bool{"req-1": true},
			want: []wal.ReconcileAction{},
		},
		{
			name: "started_live_db_uncertain_merges_without_reattach",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:b"} }),
				ev(3, wal.EventStart, "req-1", nil),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"host:a"}}},
			live: map[string]bool{"req-1": true},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a", "host:b"},
				Reason:      "live scope observed for uncertain db row",
			}},
		},
		{
			name: "terminal_from_uncertain_allowed_states",
			events: []wal.Event{
				ev(1, wal.EventTerminal, "req-s", func(e *wal.Event) {
					e.State = contract.StateSucceeded
					e.Outcome = contract.OutcomeOK
				}),
				ev(2, wal.EventTerminal, "req-p", func(e *wal.Event) {
					e.State = contract.StatePartial
					e.Outcome = contract.OutcomeOK
				}),
				ev(3, wal.EventTerminal, "req-f", func(e *wal.Event) {
					e.State = contract.StateFailed
					e.Outcome = contract.OutcomeRefused
				}),
			},
			db: []wal.DBSnapshot{
				{RequestID: "req-s", State: contract.StateUncertain, Resources: []string{"host:a"}},
				{RequestID: "req-p", State: contract.StateUncertain, Resources: []string{"host:b"}},
				{RequestID: "req-f", State: contract.StateUncertain, Resources: []string{"host:c"}},
			},
			want: []wal.ReconcileAction{
				{RequestID: "req-f", Kind: wal.ActionAdoptTerminal, TargetState: contract.StateFailed, Outcome: contract.OutcomeRefused, Resources: []string{}, UnresolvedPlans: []string{}},
				{RequestID: "req-p", Kind: wal.ActionAdoptTerminal, TargetState: contract.StatePartial, Outcome: contract.OutcomeOK, Resources: []string{}, UnresolvedPlans: []string{}},
				{RequestID: "req-s", Kind: wal.ActionAdoptTerminal, TargetState: contract.StateSucceeded, Outcome: contract.OutcomeOK, Resources: []string{}, UnresolvedPlans: []string{}},
			},
		},
		{
			name: "explicit_uncertain_preserves_db_resources_noop_when_uncertain",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:b"} }),
				ev(3, wal.EventUncertain, "req-1", func(e *wal.Event) { e.State = contract.StateUncertain }),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"host:a", "host:b"}}},
			want: []wal.ReconcileAction{},
		},
		{
			name: "explicit_uncertain_preserves_db_resources_when_running",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:b"} }),
				ev(3, wal.EventUncertain, "req-1", func(e *wal.Event) { e.State = contract.StateUncertain; e.Reason = "timeout" }),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateRunning, Resources: []string{"host:a", "host:b"}}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a", "host:b"},
				Reason:      "timeout",
			}},
		},
		{
			name: "started_live_reattach_preserves_db_resources",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:b"} }),
				ev(3, wal.EventStart, "req-1", nil),
			},
			db:   []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateQueued, Resources: []string{"host:a", "host:b"}}},
			live: map[string]bool{"req-1": true},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionReattachRunning,
				TargetState: contract.StateRunning,
				Resources:   []string{"host:a", "host:b"},
			}},
		},
		{
			name: "started_dead_mark_uncertain_preserves_db_resources",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:b"} }),
				ev(3, wal.EventStart, "req-1", nil),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateRunning, Resources: []string{"host:a", "host:b"}}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a", "host:b"},
			}},
		},
		{
			name: "reserve_then_uncertain_merges_wal_resources",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventReserve, "req-1", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
				ev(3, wal.EventUncertain, "req-1", func(e *wal.Event) {
					e.State = contract.StateUncertain
					e.Resources = []string{"host:b"}
				}),
			},
			db: []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateRunning, Resources: []string{"host:a"}}},
			want: []wal.ReconcileAction{{
				RequestID:   "req-1",
				Kind:        wal.ActionMarkUncertain,
				TargetState: contract.StateUncertain,
				Outcome:     contract.OutcomeUncertain,
				Resources:   []string{"host:a", "host:b"},
			}},
		},
		{
			name: "consistent_db_returns_empty_non_nil",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-t", nil),
				ev(2, wal.EventStart, "req-t", nil),
				ev(3, wal.EventTerminal, "req-t", func(e *wal.Event) {
					e.State = contract.StateSucceeded
					e.Outcome = contract.OutcomeOK
				}),
				ev(4, wal.EventClaim, "req-u", nil),
				ev(5, wal.EventReserve, "req-u", func(e *wal.Event) { e.Resources = []string{"host:a"} }),
				ev(6, wal.EventUncertain, "req-u", func(e *wal.Event) { e.State = contract.StateUncertain }),
				ev(7, wal.EventClaim, "req-r", nil),
				ev(8, wal.EventReserve, "req-r", func(e *wal.Event) { e.Resources = []string{"host:b"} }),
				ev(9, wal.EventStart, "req-r", nil),
				ev(10, wal.EventClaim, "req-q", nil),
			},
			db: []wal.DBSnapshot{
				{RequestID: "req-t", State: contract.StateSucceeded},
				{RequestID: "req-u", State: contract.StateUncertain, Resources: []string{"host:a"}},
				{RequestID: "req-r", State: contract.StateRunning, Resources: []string{"host:b"}},
				{RequestID: "req-q", State: contract.StateQueued},
			},
			live: map[string]bool{"req-r": true},
			want: []wal.ReconcileAction{},
		},
		{
			name: "deterministic_sort_order",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-z", nil),
				ev(2, wal.EventClaim, "req-a", nil),
				ev(3, wal.EventClaim, "req-m", nil),
			},
			want: []wal.ReconcileAction{
				{RequestID: "req-a", Kind: wal.ActionReleaseUnstartedClaim, TargetState: contract.StateQueued, Resources: []string{}},
				{RequestID: "req-m", Kind: wal.ActionReleaseUnstartedClaim, TargetState: contract.StateQueued, Resources: []string{}},
				{RequestID: "req-z", Kind: wal.ActionReleaseUnstartedClaim, TargetState: contract.StateQueued, Resources: []string{}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := wal.PlanReconciliation(tc.events, tc.db, tc.live)
			if err != nil {
				t.Fatalf("PlanReconciliation: %v", err)
			}
			if got == nil {
				t.Fatal("got nil slice, want non-nil")
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %d actions %+v, want %d %+v", len(got), got, len(tc.want), tc.want)
			}
			for i := range tc.want {
				g, w := got[i], tc.want[i]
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
	ts := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	ev := func(seq uint64, kind wal.EventKind, id string, mod func(*wal.Event)) wal.Event {
		e := wal.Event{Seq: seq, Time: ts, Kind: kind, RequestID: id}
		if mod != nil {
			mod(&e)
		}
		return e
	}

	cases := []struct {
		name    string
		events  []wal.Event
		db      []wal.DBSnapshot
		live    map[string]bool
		wantErr error
	}{
		{
			name: "duplicate_db_snapshot",
			db: []wal.DBSnapshot{
				{RequestID: "req-1", State: contract.StateQueued},
				{RequestID: "req-1", State: contract.StateRunning},
			},
			wantErr: wal.ErrInvalidEvent,
		},
		{
			name: "start_without_claim",
			events: []wal.Event{
				ev(1, wal.EventStart, "req-1", nil),
			},
			wantErr: wal.ErrInvalidEvent,
		},
		{
			name: "event_after_terminal",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventTerminal, "req-1", func(e *wal.Event) {
					e.State = contract.StateSucceeded
					e.Outcome = contract.OutcomeOK
				}),
				ev(3, wal.EventStart, "req-1", nil),
			},
			wantErr: wal.ErrInvalidEvent,
		},
		{
			name: "multiple_terminals",
			events: []wal.Event{
				ev(1, wal.EventTerminal, "req-1", func(e *wal.Event) {
					e.State = contract.StateFailed
					e.Outcome = contract.OutcomeRefused
				}),
				ev(2, wal.EventTerminal, "req-1", func(e *wal.Event) {
					e.State = contract.StateSucceeded
					e.Outcome = contract.OutcomeOK
				}),
			},
			wantErr: wal.ErrInvalidEvent,
		},
		{
			name: "event_after_override",
			events: []wal.Event{
				ev(1, wal.EventOverride, "req-1", func(e *wal.Event) {
					e.State = contract.StateFailed
					e.Outcome = contract.OutcomeRefused
					e.Reason = "abort"
				}),
				ev(2, wal.EventUncertain, "req-1", func(e *wal.Event) {
					e.State = contract.StateUncertain
				}),
			},
			wantErr: wal.ErrInvalidEvent,
		},
		{
			name: "non_monotonic_sequence",
			events: []wal.Event{
				ev(2, wal.EventClaim, "req-1", nil),
				ev(1, wal.EventClaim, "req-2", nil),
			},
			wantErr: wal.ErrSequenceMismatch,
		},
		{
			name: "invalid_db_state",
			db: []wal.DBSnapshot{
				{RequestID: "req-1", State: "invalid"},
			},
			wantErr: contract.ErrInvalidState,
		},
		{
			name:    "invalid_live_scope_id",
			live:    map[string]bool{"bad id": true},
			wantErr: wal.ErrInvalidEvent,
		},
		{
			name: "terminal_canceled_from_uncertain_rejected",
			events: []wal.Event{
				ev(1, wal.EventTerminal, "req-1", func(e *wal.Event) {
					e.State = contract.StateCanceled
					e.Outcome = contract.OutcomeCanceled
				}),
			},
			db:      []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"host:a"}}},
			wantErr: contract.ErrInvalidTransition,
		},
		{
			name: "terminal_expired_from_uncertain_rejected",
			events: []wal.Event{
				ev(1, wal.EventTerminal, "req-1", func(e *wal.Event) {
					e.State = contract.StateExpired
					e.Outcome = contract.OutcomeCanceled
				}),
			},
			db:      []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"host:a"}}},
			wantErr: contract.ErrInvalidTransition,
		},
		{
			name: "terminal_canceled_after_wal_uncertain_with_lagging_db_rejected",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventStart, "req-1", nil),
				ev(3, wal.EventUncertain, "req-1", func(e *wal.Event) {
					e.State = contract.StateUncertain
				}),
				ev(4, wal.EventTerminal, "req-1", func(e *wal.Event) {
					e.State = contract.StateCanceled
					e.Outcome = contract.OutcomeCanceled
				}),
			},
			db:      []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateRunning, Resources: []string{"host:a"}}},
			wantErr: contract.ErrInvalidTransition,
		},
		{
			name: "claim_only_against_terminal_db_rejected",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
			},
			db:      []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateSucceeded}},
			wantErr: contract.ErrInvalidTransition,
		},
		{
			name: "start_against_terminal_db_rejected",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventStart, "req-1", nil),
			},
			db:      []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateSucceeded}},
			wantErr: contract.ErrInvalidTransition,
		},
		{
			name: "uncertain_against_terminal_db_rejected",
			events: []wal.Event{
				ev(1, wal.EventClaim, "req-1", nil),
				ev(2, wal.EventStart, "req-1", nil),
				ev(3, wal.EventUncertain, "req-1", func(e *wal.Event) {
					e.State = contract.StateUncertain
				}),
			},
			db:      []wal.DBSnapshot{{RequestID: "req-1", State: contract.StateSucceeded}},
			wantErr: contract.ErrInvalidTransition,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := wal.PlanReconciliation(tc.events, tc.db, tc.live); !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}
