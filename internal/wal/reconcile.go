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
	DeployRef string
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
	RequestID         string
	Kind              ReconcileKind
	TargetState       contract.RequestState
	Outcome           contract.Outcome
	TargetKey         string
	DeployRef         string
	LatchFailedDeploy bool
	RequestMeta       *RequestMetadata
	Resources         []string
	Reason            string
	UnresolvedPlans   []string
}

type normalizedDB struct {
	present   bool
	state     contract.RequestState
	deployRef string
	resources []string
}

type foldedRequest struct {
	claimed   bool
	started   bool
	targetKey string
	deployRef string
	meta      *RequestMetadata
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

func mergeCanonicalResources(a, b []string) ([]string, error) {
	if len(a) == 0 {
		return nonNilClone(b), nil
	}
	if len(b) == 0 {
		return nonNilClone(a), nil
	}
	combined := make([]string, 0, len(a)+len(b))
	combined = append(combined, a...)
	combined = append(combined, b...)
	return contract.CanonicalResources(combined...)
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
		if !validOptionalText(row.DeployRef) {
			return nil, fmt.Errorf("%w: db row %q has invalid deploy_ref %q", ErrInvalidEvent, row.RequestID, row.DeployRef)
		}
		var canon []string
		if len(row.Resources) > 0 {
			var err error
			canon, err = contract.CanonicalResources(row.Resources...)
			if err != nil {
				return nil, fmt.Errorf("%w: db row %q: %w", contract.ErrInvalidResource, row.RequestID, err)
			}
		}
		dbByID[row.RequestID] = normalizedDB{present: true, state: row.State, deployRef: row.DeployRef, resources: canon}
	}

	for id, live := range liveScopes {
		if live && !validRequestID(id) {
			return nil, fmt.Errorf("%w: invalid live scope request_id %q", ErrInvalidEvent, id)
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
			if evCopy.RequestMeta != nil {
				req.meta = evCopy.RequestMeta
				if req.targetKey == "" {
					req.targetKey = evCopy.RequestMeta.TargetKey
				}
				if req.deployRef == "" && evCopy.RequestMeta.CallerDeployRef != "" {
					req.deployRef = evCopy.RequestMeta.CallerDeployRef
				}
			}
			req.claimed = true
		case EventReserve:
			if req.started || req.uncertain != nil {
				return nil, fmt.Errorf("%w: reserve after start/uncertain for %q", ErrInvalidEvent, ev.RequestID)
			}
			merged, err := mergeCanonicalResources(req.resources, evCopy.Resources)
			if err != nil {
				return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, ev.RequestID, err)
			}
			if ev.TargetKey != "" {
				req.targetKey = ev.TargetKey
			}
			if ev.DeployRef != "" {
				req.deployRef = ev.DeployRef
			}
			req.resources = merged
		case EventStart:
			if !req.claimed {
				return nil, fmt.Errorf("%w: start without prior claim for %q", ErrInvalidEvent, ev.RequestID)
			}
			if req.uncertain != nil {
				return nil, fmt.Errorf("%w: start after uncertain for %q", ErrInvalidEvent, ev.RequestID)
			}
			if ev.TargetKey != "" {
				req.targetKey = ev.TargetKey
			}
			if ev.DeployRef != "" {
				req.deployRef = ev.DeployRef
			}
			req.started = true
		case EventUncertain:
			if len(evCopy.Resources) > 0 {
				merged, err := mergeCanonicalResources(req.resources, evCopy.Resources)
				if err != nil {
					return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, ev.RequestID, err)
				}
				req.resources = merged
			}
			if ev.TargetKey != "" {
				req.targetKey = ev.TargetKey
			}
			if ev.DeployRef != "" {
				req.deployRef = ev.DeployRef
			}
			req.uncertain = &evCopy
		case EventTerminal, EventOverride:
			if ev.TargetKey != "" {
				req.targetKey = ev.TargetKey
			}
			if ev.DeployRef != "" {
				req.deployRef = ev.DeployRef
			}
			req.terminal = &evCopy
		}
	}

	allIDs := make(map[string]struct{}, len(byID)+len(dbByID)+len(liveScopes))
	for reqID := range byID {
		allIDs[reqID] = struct{}{}
	}
	for reqID := range dbByID {
		allIDs[reqID] = struct{}{}
	}
	for reqID, live := range liveScopes {
		if live {
			allIDs[reqID] = struct{}{}
		}
	}

	actions := make([]ReconcileAction, 0, len(allIDs))
	for reqID := range allIDs {
		req := byID[reqID]
		snap := dbByID[reqID]
		live := liveScopes[reqID]

		if req == nil {
			if snap.present && snap.state.IsTerminal() {
				if live || len(snap.resources) > 0 {
					return nil, fmt.Errorf("reconcile request %q: db row already terminal %q without wal record: %w", reqID, snap.state, contract.ErrInvalidTransition)
				}
				continue
			}
			switch {
			case live:
				if !snap.present || snap.state != contract.StateUncertain {
					actions = append(actions, ReconcileAction{
						RequestID:   reqID,
						Kind:        ActionMarkUncertain,
						TargetState: contract.StateUncertain,
						Outcome:     contract.OutcomeUncertain,
						Resources:   nonNilClone(snap.resources),
						Reason:      "live scope observed without wal record",
					})
				}
			case snap.present && snap.state == contract.StateRunning:
				actions = append(actions, ReconcileAction{
					RequestID:   reqID,
					Kind:        ActionMarkUncertain,
					TargetState: contract.StateUncertain,
					Outcome:     contract.OutcomeUncertain,
					Resources:   nonNilClone(snap.resources),
					Reason:      "db row running without wal record",
				})
			case snap.present && snap.state == contract.StateUncertain:
				// Preserve uncertainty and held reservations.
			case snap.present && len(snap.resources) > 0:
				actions = append(actions, ReconcileAction{
					RequestID:   reqID,
					Kind:        ActionMarkUncertain,
					TargetState: contract.StateUncertain,
					Outcome:     contract.OutcomeUncertain,
					Resources:   nonNilClone(snap.resources),
					Reason:      "db row holds reservations without wal record",
				})
			}
			continue
		}

		switch {
		case req.terminal != nil:
			ev := req.terminal
			if (snap.present && snap.state == contract.StateUncertain) || req.uncertain != nil {
				if err := contract.ValidateTransition(contract.StateUncertain, ev.State, contract.TransitionOptions{ViaReconcile: true}); err != nil {
					return nil, fmt.Errorf("reconcile request %q: %w", reqID, err)
				}
			}
			wantTarget := ev.TargetKey
			if wantTarget == "" {
				wantTarget = req.targetKey
			}
			wantRef := ev.DeployRef
			if wantRef == "" {
				wantRef = req.deployRef
			}
			refLag := wantRef != "" && snap.deployRef != wantRef
			if !snap.present || !snap.state.IsTerminal() || snap.state != ev.State || len(snap.resources) > 0 || refLag {
				actions = append(actions, ReconcileAction{
					RequestID:         reqID,
					Kind:              ActionAdoptTerminal,
					TargetState:       ev.State,
					Outcome:           ev.Outcome,
					TargetKey:         wantTarget,
					DeployRef:         wantRef,
					LatchFailedDeploy: ev.LatchFailedDeploy,
					RequestMeta:       cloneRequestMeta(req.meta),
					Resources:         []string{},
					Reason:            ev.Reason,
					UnresolvedPlans:   nonNilClone(ev.UnresolvedPlans),
				})
			}
		case snap.present && snap.state.IsTerminal():
			return nil, fmt.Errorf("reconcile request %q: db row already terminal %q without wal terminal: %w", reqID, snap.state, contract.ErrInvalidTransition)
		case req.uncertain != nil:
			wantRes, err := mergeCanonicalResources(snap.resources, req.resources)
			if err != nil {
				return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, reqID, err)
			}
			refLag := req.deployRef != "" && snap.deployRef != req.deployRef
			if !snap.present || snap.state != contract.StateUncertain || !slices.Equal(snap.resources, wantRes) || refLag {
				actions = append(actions, ReconcileAction{
					RequestID:   reqID,
					Kind:        ActionMarkUncertain,
					TargetState: contract.StateUncertain,
					Outcome:     contract.OutcomeUncertain,
					TargetKey:   req.targetKey,
					DeployRef:   req.deployRef,
					RequestMeta: cloneRequestMeta(req.meta),
					Resources:   wantRes,
					Reason:      req.uncertain.Reason,
				})
			}
		case req.started:
			wantRes, err := mergeCanonicalResources(snap.resources, req.resources)
			if err != nil {
				return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, reqID, err)
			}
			refLag := req.deployRef != "" && snap.deployRef != req.deployRef
			if live {
				if snap.present && snap.state == contract.StateUncertain {
					if !slices.Equal(snap.resources, wantRes) || refLag {
						actions = append(actions, ReconcileAction{
							RequestID:   reqID,
							Kind:        ActionMarkUncertain,
							TargetState: contract.StateUncertain,
							Outcome:     contract.OutcomeUncertain,
							TargetKey:   req.targetKey,
							DeployRef:   req.deployRef,
							RequestMeta: cloneRequestMeta(req.meta),
							Resources:   wantRes,
							Reason:      "live scope observed for uncertain db row",
						})
					}
				} else if !snap.present || snap.state != contract.StateRunning || !slices.Equal(snap.resources, wantRes) || refLag {
					actions = append(actions, ReconcileAction{
						RequestID:   reqID,
						Kind:        ActionReattachRunning,
						TargetState: contract.StateRunning,
						TargetKey:   req.targetKey,
						DeployRef:   req.deployRef,
						RequestMeta: cloneRequestMeta(req.meta),
						Resources:   wantRes,
					})
				}
			} else if !snap.present || snap.state != contract.StateUncertain || !slices.Equal(snap.resources, wantRes) || refLag {
				actions = append(actions, ReconcileAction{
					RequestID:   reqID,
					Kind:        ActionMarkUncertain,
					TargetState: contract.StateUncertain,
					Outcome:     contract.OutcomeUncertain,
					TargetKey:   req.targetKey,
					DeployRef:   req.deployRef,
					RequestMeta: cloneRequestMeta(req.meta),
					Resources:   wantRes,
				})
			}
		default:
			wantRes, err := mergeCanonicalResources(snap.resources, req.resources)
			if err != nil {
				return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, reqID, err)
			}
			refLag := req.deployRef != "" && snap.deployRef != req.deployRef
			if !live && len(wantRes) == 0 && !(snap.present && snap.state == contract.StateUncertain) {
				if !snap.present || snap.state != contract.StateQueued {
					actions = append(actions, ReconcileAction{
						RequestID:   reqID,
						Kind:        ActionReleaseUnstartedClaim,
						TargetState: contract.StateQueued,
						Resources:   []string{},
					})
				}
			} else if !snap.present || snap.state != contract.StateUncertain || !slices.Equal(snap.resources, wantRes) || refLag {
				reason := "live scope observed without start event"
				if !live {
					if snap.present && snap.state == contract.StateUncertain {
						reason = "wal claim cannot release uncertain db row"
					} else {
						reason = "pre-start reservation requires reconciliation"
					}
				}
				actions = append(actions, ReconcileAction{
					RequestID:   reqID,
					Kind:        ActionMarkUncertain,
					TargetState: contract.StateUncertain,
					Outcome:     contract.OutcomeUncertain,
					TargetKey:   req.targetKey,
					DeployRef:   req.deployRef,
					RequestMeta: cloneRequestMeta(req.meta),
					Resources:   wantRes,
					Reason:      reason,
				})
			}
		}
	}

	slices.SortFunc(actions, func(a, b ReconcileAction) int {
		return cmp.Compare(a.RequestID, b.RequestID)
	})
	return actions, nil
}
