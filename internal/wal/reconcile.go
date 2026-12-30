package wal

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

// DBSnapshot captures a database row's current state and reserved resources for
// standby-failover reconciliation.
type DBSnapshot struct {
	RequestID string
	State     contract.RequestState
	Resources []string
}

// ReconcileKind names the recovery action required to align DB state with the WAL.
type ReconcileKind string

const (
	ActionAdoptTerminal         ReconcileKind = "adopt_terminal"
	ActionMarkUncertain         ReconcileKind = "mark_uncertain"
	ActionReattachRunning       ReconcileKind = "reattach_running"
	ActionReleaseUnstartedClaim ReconcileKind = "release_unstarted_claim"
)

// ReconcileAction describes one deterministic reconciliation step for a request.
type ReconcileAction struct {
	RequestID       string
	Kind            ReconcileKind
	TargetState     contract.RequestState
	Outcome         contract.Outcome
	Resources       []string
	Reason          string
	UnresolvedPlans []string
}

type normalizedDB struct {
	present   bool
	state     contract.RequestState
	resources []string
}

type foldedRequest struct {
	claimed   bool
	started   bool
	resources []string
	uncertain *Event
	terminal  *Event
}

func nonNilClone(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	return slices.Clone(in)
}

// PlanReconciliation folds committed WAL events against a possibly lagging DB
// snapshot and observed live execution scopes. The WAL wins on divergence, and
// any request that reached EventStart never returns to queued.
func PlanReconciliation(events []Event, db []DBSnapshot, liveScopes map[string]bool) ([]ReconcileAction, error) {
	dbByID := make(map[string]normalizedDB, len(db))
	for _, row := range db {
		if !validRequestID(row.RequestID) {
			return nil, fmt.Errorf("%w: invalid db request_id %q", ErrInvalidEvent, row.RequestID)
		}
		if _, exists := dbByID[row.RequestID]; exists {
			return nil, fmt.Errorf("%w: duplicate db snapshot for %q", ErrInvalidEvent, row.RequestID)
		}
		if row.State != "" && !row.State.Valid() {
			return nil, fmt.Errorf("%w: db row %q has %q", contract.ErrInvalidState, row.RequestID, row.State)
		}
		var canon []string
		if len(row.Resources) > 0 {
			var err error
			canon, err = contract.CanonicalResources(row.Resources...)
			if err != nil {
				return nil, fmt.Errorf("%w: db row %q: %w", contract.ErrInvalidResource, row.RequestID, err)
			}
		}
		dbByID[row.RequestID] = normalizedDB{
			present:   true,
			state:     row.State,
			resources: canon,
		}
	}

	var prevSeq uint64
	byID := make(map[string]*foldedRequest)
	for _, ev := range events {
		if err := validateEvent(ev, true); err != nil {
			return nil, err
		}
		if ev.Seq <= prevSeq {
			return nil, fmt.Errorf("%w: got %d after %d", ErrSequenceMismatch, ev.Seq, prevSeq)
		}
		prevSeq = ev.Seq

		req := byID[ev.RequestID]
		if req == nil {
			req = &foldedRequest{}
			byID[ev.RequestID] = req
		}
		if req.terminal != nil {
			return nil, fmt.Errorf("%w: %s after terminal for %q", ErrInvalidEvent, ev.Kind, ev.RequestID)
		}

		evCopy := cloneEvent(ev)
		switch ev.Kind {
		case EventClaim:
			if req.started || req.uncertain != nil {
				return nil, fmt.Errorf("%w: claim after start/uncertain for %q", ErrInvalidEvent, ev.RequestID)
			}
			req.claimed = true
		case EventReserve:
			if req.started || req.uncertain != nil {
				return nil, fmt.Errorf("%w: reserve after start/uncertain for %q", ErrInvalidEvent, ev.RequestID)
			}
			req.resources = evCopy.Resources
		case EventStart:
			if !req.claimed {
				return nil, fmt.Errorf("%w: start without prior claim for %q", ErrInvalidEvent, ev.RequestID)
			}
			if req.uncertain != nil {
				return nil, fmt.Errorf("%w: start after uncertain for %q", ErrInvalidEvent, ev.RequestID)
			}
			req.started = true
		case EventUncertain:
			if len(evCopy.Resources) > 0 {
				req.resources = evCopy.Resources
			}
			req.uncertain = &evCopy
		case EventTerminal, EventOverride:
			req.terminal = &evCopy
		}
	}

	actions := make([]ReconcileAction, 0, len(byID))
	for reqID, req := range byID {
		snap := dbByID[reqID]
		live := liveScopes[reqID]

		switch {
		case req.terminal != nil:
			ev := req.terminal
			if !snap.present || !snap.state.IsTerminal() || snap.state != ev.State || len(snap.resources) > 0 {
				actions = append(actions, ReconcileAction{
					RequestID:       reqID,
					Kind:            ActionAdoptTerminal,
					TargetState:     ev.State,
					Outcome:         ev.Outcome,
					Resources:       []string{},
					Reason:          ev.Reason,
					UnresolvedPlans: nonNilClone(ev.UnresolvedPlans),
				})
			}
		case req.uncertain != nil:
			wantRes := nonNilClone(req.resources)
			if !snap.present || snap.state != contract.StateUncertain || !slices.Equal(snap.resources, wantRes) {
				actions = append(actions, ReconcileAction{
					RequestID:   reqID,
					Kind:        ActionMarkUncertain,
					TargetState: contract.StateUncertain,
					Outcome:     contract.OutcomeUncertain,
					Resources:   wantRes,
					Reason:      req.uncertain.Reason,
				})
			}
		case req.started:
			wantRes := nonNilClone(req.resources)
			if live {
				if !snap.present || snap.state != contract.StateRunning || !slices.Equal(snap.resources, wantRes) {
					actions = append(actions, ReconcileAction{
						RequestID:   reqID,
						Kind:        ActionReattachRunning,
						TargetState: contract.StateRunning,
						Resources:   wantRes,
					})
				}
			} else if !snap.present || snap.state != contract.StateUncertain || !slices.Equal(snap.resources, wantRes) {
				actions = append(actions, ReconcileAction{
					RequestID:   reqID,
					Kind:        ActionMarkUncertain,
					TargetState: contract.StateUncertain,
					Outcome:     contract.OutcomeUncertain,
					Resources:   wantRes,
				})
			}
		default:
			if !live {
				if !snap.present || snap.state != contract.StateQueued || len(snap.resources) > 0 {
					actions = append(actions, ReconcileAction{
						RequestID:   reqID,
						Kind:        ActionReleaseUnstartedClaim,
						TargetState: contract.StateQueued,
						Resources:   []string{},
					})
				}
			} else {
				wantRes := nonNilClone(req.resources)
				if !snap.present || snap.state != contract.StateUncertain || !slices.Equal(snap.resources, wantRes) {
					actions = append(actions, ReconcileAction{
						RequestID:   reqID,
						Kind:        ActionMarkUncertain,
						TargetState: contract.StateUncertain,
						Outcome:     contract.OutcomeUncertain,
						Resources:   wantRes,
						Reason:      "live scope observed without start event",
					})
				}
			}
		}
	}

	slices.SortFunc(actions, func(a, b ReconcileAction) int {
		return cmp.Compare(a.RequestID, b.RequestID)
	})
	return actions, nil
}
