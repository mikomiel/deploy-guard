package wal

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

// DBSnapshot captures a database row's current state, callers, and reserved
// resources for standby-failover reconciliation.
type DBSnapshot struct {
	RequestID    string
	State        contract.RequestState
	DeployRef    string
	SupersededBy string
	Resources    []string
	Callers      []CallerRecord
}

// ReconcileKind names the recovery action required to align DB state with the WAL.
type ReconcileKind string

const (
	ActionAdoptTerminal         ReconcileKind = "adopt_terminal"
	ActionMarkUncertain         ReconcileKind = "mark_uncertain"
	ActionReattachRunning       ReconcileKind = "reattach_running"
	ActionReleaseUnstartedClaim ReconcileKind = "release_unstarted_claim"
	ActionSyncQueue             ReconcileKind = "sync_queue"
)

// ReconcileAction describes one deterministic reconciliation step for a request.
type ReconcileAction struct {
	RequestID         string
	Kind              ReconcileKind
	TargetState       contract.RequestState
	Outcome           contract.Outcome
	TargetKey         string
	DeployRef         string
	SupersededBy      string
	LatchFailedDeploy bool
	RequestMeta       *RequestMetadata
	Callers           []CallerRecord
	RequestResources  []string
	Resources         []string
	Reason            string
	UnresolvedPlans   []string
	CreatedAt         time.Time
	FirstSeq          uint64
}

type callerKey struct {
	caller string
	key    string
}

type normalizedDB struct {
	present      bool
	state        contract.RequestState
	deployRef    string
	supersededBy string
	resources    []string
	callers      []CallerRecord
}

type foldedRequest struct {
	firstSeq          uint64
	seen              bool
	enqueued          bool
	queueState        contract.RequestState
	approved          bool
	claimed           bool
	reserved          bool
	started           bool
	hasPreClaim       bool
	createdAt         time.Time
	targetKey         string
	deployRef         string
	meta              *RequestMetadata
	enqueuedResources []string
	reservedResources []string
	callers           map[callerKey]bool
	uncertain         *Event
	terminal          *Event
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

func sortCallerRecords(in []CallerRecord) []CallerRecord {
	if len(in) == 0 {
		return nil
	}
	out := slices.Clone(in)
	slices.SortFunc(out, func(a, b CallerRecord) int {
		if c := cmp.Compare(a.CallerID, b.CallerID); c != 0 {
			return c
		}
		return cmp.Compare(a.IdempotencyKey, b.IdempotencyKey)
	})
	return out
}

func sortedCallersFromMap(m map[callerKey]bool) []CallerRecord {
	if len(m) == 0 {
		return nil
	}
	out := make([]CallerRecord, 0, len(m))
	for ck, canceled := range m {
		out = append(out, CallerRecord{
			CallerID:       ck.caller,
			IdempotencyKey: ck.key,
			Canceled:       canceled,
		})
	}
	return sortCallerRecords(out)
}

func reqMetaWithCallers(req *foldedRequest, callers []CallerRecord) *RequestMetadata {
	if req.meta == nil {
		return nil
	}
	cp := cloneRequestMeta(req.meta)
	if len(callers) > 0 {
		cp.Callers = slices.Clone(callers)
	}
	return cp
}

func synthResources(req *foldedRequest) ([]string, error) {
	return mergeCanonicalResources(req.enqueuedResources, req.reservedResources)
}

func checkCallersLag(want []CallerRecord, snap normalizedDB, reqID string) (bool, error) {
	if !snap.present || len(want) == 0 {
		return false, nil
	}
	snapMap := make(map[callerKey]bool, len(snap.callers))
	for _, sc := range snap.callers {
		snapMap[callerKey{sc.CallerID, sc.IdempotencyKey}] = sc.Canceled
	}
	lag := false
	for _, wc := range want {
		snapCanceled, exists := snapMap[callerKey{wc.CallerID, wc.IdempotencyKey}]
		if !exists {
			lag = true
			continue
		}
		if snapCanceled && !wc.Canceled {
			return false, fmt.Errorf("reconcile request %q: db caller (%q, %q) canceled without wal event: %w",
				reqID, wc.CallerID, wc.IdempotencyKey, contract.ErrInvalidTransition)
		}
		if !snapCanceled && wc.Canceled {
			lag = true
		}
	}
	return lag, nil
}

func isPreClaimTerminalState(s contract.RequestState) bool {
	return s == contract.StateCanceled || s == contract.StateSuperseded || s == contract.StateRefused || s == contract.StateExpired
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
		if !validOptionalText(row.SupersededBy) {
			return nil, fmt.Errorf("%w: db row %q has invalid superseded_by %q", ErrInvalidEvent, row.RequestID, row.SupersededBy)
		}
		var canon []string
		if len(row.Resources) > 0 {
			var err error
			canon, err = contract.CanonicalResources(row.Resources...)
			if err != nil {
				return nil, fmt.Errorf("%w: db row %q: %w", contract.ErrInvalidResource, row.RequestID, err)
			}
		}
		seenCallers := make(map[callerKey]struct{}, len(row.Callers))
		for _, c := range row.Callers {
			if err := validateCallerRecord(c); err != nil {
				return nil, fmt.Errorf("%w: db row %q: %w", ErrInvalidEvent, row.RequestID, err)
			}
			ck := callerKey{c.CallerID, c.IdempotencyKey}
			if _, dup := seenCallers[ck]; dup {
				return nil, fmt.Errorf("%w: db row %q has duplicate caller (%q, %q)", ErrInvalidEvent, row.RequestID, c.CallerID, c.IdempotencyKey)
			}
			seenCallers[ck] = struct{}{}
		}
		dbByID[row.RequestID] = normalizedDB{
			present:      true,
			state:        row.State,
			deployRef:    row.DeployRef,
			supersededBy: row.SupersededBy,
			resources:    canon,
			callers:      sortCallerRecords(row.Callers),
		}
	}

	for id, live := range liveScopes {
		if live && !validRequestID(id) {
			return nil, fmt.Errorf("%w: invalid live scope request_id %q", ErrInvalidEvent, id)
		}
	}

	var prevSeq uint64
	byID := make(map[string]*foldedRequest)
	callerOwner := make(map[callerKey]string)
	claimCaller := func(reqID string, ck callerKey) error {
		if owner, exists := callerOwner[ck]; exists && owner != reqID {
			return fmt.Errorf("%w: caller (%q, %q) claimed by both %q and %q", ErrInvalidEvent, ck.caller, ck.key, owner, reqID)
		}
		callerOwner[ck] = reqID
		return nil
	}

	for _, ev := range events {
		if err := validateEvent(ev, true); err != nil {
			return nil, err
		}
		if ev.Seq <= prevSeq {
			return nil, fmt.Errorf("%w: got %d after %d", ErrSequenceMismatch, ev.Seq, prevSeq)
		}
		prevSeq = ev.Seq
		if ev.Kind == EventRecordHold || ev.Kind == EventClearHold {
			continue
		}

		req := byID[ev.RequestID]
		if req == nil {
			req = &foldedRequest{
				firstSeq: ev.Seq,
				callers:  make(map[callerKey]bool),
			}
			byID[ev.RequestID] = req
		}
		if req.terminal != nil {
			return nil, fmt.Errorf("%w: %s after terminal for %q", ErrInvalidEvent, ev.Kind, ev.RequestID)
		}

		evCopy := cloneEvent(ev)
		switch ev.Kind {
		case EventEnqueue:
			if req.seen {
				return nil, fmt.Errorf("%w: enqueue must be first event for %q", ErrInvalidEvent, ev.RequestID)
			}
			ck := callerKey{evCopy.RequestMeta.CallerID, evCopy.RequestMeta.IdempotencyKey}
			if err := claimCaller(ev.RequestID, ck); err != nil {
				return nil, err
			}
			req.enqueued = true
			req.hasPreClaim = true
			req.queueState = ev.State
			req.createdAt = ev.Time
			req.meta = evCopy.RequestMeta
			req.targetKey = evCopy.RequestMeta.TargetKey
			req.deployRef = evCopy.RequestMeta.CallerDeployRef
			req.enqueuedResources = nonNilClone(evCopy.Resources)
			req.callers[ck] = false
		case EventJoin:
			if req.claimed || req.reserved || req.started || req.uncertain != nil {
				return nil, fmt.Errorf("%w: join after claim/reserve/start/uncertain for %q", ErrInvalidEvent, ev.RequestID)
			}
			if req.enqueued && req.queueState == contract.StateWaitingApproval {
				return nil, fmt.Errorf("%w: join on waiting_approval request %q", ErrInvalidEvent, ev.RequestID)
			}
			ck := callerKey{evCopy.Caller.CallerID, evCopy.Caller.IdempotencyKey}
			if _, exists := req.callers[ck]; exists {
				return nil, fmt.Errorf("%w: duplicate join caller (%q, %q) for %q", ErrInvalidEvent, ck.caller, ck.key, ev.RequestID)
			}
			if err := claimCaller(ev.RequestID, ck); err != nil {
				return nil, err
			}
			req.callers[ck] = false
			req.hasPreClaim = true
		case EventApprove:
			if req.claimed || req.reserved || req.started || req.uncertain != nil || req.approved {
				return nil, fmt.Errorf("%w: invalid approve for %q", ErrInvalidEvent, ev.RequestID)
			}
			if req.enqueued && req.queueState != contract.StateWaitingApproval {
				return nil, fmt.Errorf("%w: approve on non-waiting_approval request %q (%q)", ErrInvalidEvent, ev.RequestID, req.queueState)
			}
			req.approved = true
			req.queueState = contract.StateQueued
			req.hasPreClaim = true
		case EventCancelCaller:
			if req.claimed || req.reserved || req.started || req.uncertain != nil {
				return nil, fmt.Errorf("%w: cancel_caller after claim/reserve/start/uncertain for %q", ErrInvalidEvent, ev.RequestID)
			}
			ck := callerKey{evCopy.Caller.CallerID, evCopy.Caller.IdempotencyKey}
			if err := claimCaller(ev.RequestID, ck); err != nil {
				return nil, err
			}
			if req.enqueued {
				canceled, exists := req.callers[ck]
				if !exists || canceled {
					return nil, fmt.Errorf("%w: cancel_caller for unknown or already-canceled caller (%q, %q) on %q",
						ErrInvalidEvent, ck.caller, ck.key, ev.RequestID)
				}
				req.callers[ck] = true
				remaining := 0
				for _, c := range req.callers {
					if !c {
						remaining++
					}
				}
				if ev.State == contract.StateCanceled && remaining > 0 {
					return nil, fmt.Errorf("%w: final cancel_caller with %d active caller(s) remaining on %q", ErrInvalidEvent, remaining, ev.RequestID)
				}
				if ev.State == "" && remaining == 0 {
					return nil, fmt.Errorf("%w: partial cancel_caller on last active caller for %q", ErrInvalidEvent, ev.RequestID)
				}
			} else {
				if req.callers[ck] {
					return nil, fmt.Errorf("%w: duplicate cancel_caller (%q, %q) on %q", ErrInvalidEvent, ck.caller, ck.key, ev.RequestID)
				}
				req.callers[ck] = true
			}
			req.hasPreClaim = true
			if ev.State == contract.StateCanceled {
				req.terminal = &evCopy
			}
		case EventClaim:
			if req.started || req.uncertain != nil {
				return nil, fmt.Errorf("%w: claim after start/uncertain for %q", ErrInvalidEvent, ev.RequestID)
			}
			if req.enqueued && req.queueState == contract.StateWaitingApproval {
				return nil, fmt.Errorf("%w: claim on waiting_approval request %q", ErrInvalidEvent, ev.RequestID)
			}
			if evCopy.RequestMeta != nil {
				if len(evCopy.RequestMeta.Callers) > 0 {
					for _, c := range evCopy.RequestMeta.Callers {
						ck := callerKey{c.CallerID, c.IdempotencyKey}
						if err := claimCaller(ev.RequestID, ck); err != nil {
							return nil, err
						}
						if prevCanceled, exists := req.callers[ck]; exists && prevCanceled && !c.Canceled {
							return nil, fmt.Errorf("%w: claim request_meta.callers revives canceled caller (%q, %q) on %q",
								ErrInvalidEvent, ck.caller, ck.key, ev.RequestID)
						}
					}
					if req.enqueued {
						if len(evCopy.RequestMeta.Callers) != len(req.callers) {
							return nil, fmt.Errorf("%w: claim request_meta.callers count mismatch for %q", ErrInvalidEvent, ev.RequestID)
						}
						for _, c := range evCopy.RequestMeta.Callers {
							ck := callerKey{c.CallerID, c.IdempotencyKey}
							wantCanceled, exists := req.callers[ck]
							if !exists || wantCanceled != c.Canceled {
								return nil, fmt.Errorf("%w: claim request_meta.callers mismatch for (%q, %q) on %q",
									ErrInvalidEvent, ck.caller, ck.key, ev.RequestID)
							}
						}
					} else {
						for _, c := range evCopy.RequestMeta.Callers {
							req.callers[callerKey{c.CallerID, c.IdempotencyKey}] = c.Canceled
						}
					}
				} else {
					ck := callerKey{evCopy.RequestMeta.CallerID, evCopy.RequestMeta.IdempotencyKey}
					if err := claimCaller(ev.RequestID, ck); err != nil {
						return nil, err
					}
				}
				if req.meta == nil {
					req.meta = evCopy.RequestMeta
					if req.targetKey == "" {
						req.targetKey = evCopy.RequestMeta.TargetKey
					}
					if req.deployRef == "" && evCopy.RequestMeta.CallerDeployRef != "" {
						req.deployRef = evCopy.RequestMeta.CallerDeployRef
					}
				} else {
					if evCopy.RequestMeta.NotBefore.IsZero() {
						evCopy.RequestMeta.NotBefore = req.meta.NotBefore
					}
					req.meta = evCopy.RequestMeta
				}
			}
			req.claimed = true
		case EventReserve:
			if req.started || req.uncertain != nil {
				return nil, fmt.Errorf("%w: reserve after start/uncertain for %q", ErrInvalidEvent, ev.RequestID)
			}
			merged, err := mergeCanonicalResources(req.reservedResources, evCopy.Resources)
			if err != nil {
				return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, ev.RequestID, err)
			}
			if ev.TargetKey != "" {
				req.targetKey = ev.TargetKey
			}
			if ev.DeployRef != "" {
				req.deployRef = ev.DeployRef
			}
			req.reserved = true
			req.reservedResources = merged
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
				merged, err := mergeCanonicalResources(req.reservedResources, evCopy.Resources)
				if err != nil {
					return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, ev.RequestID, err)
				}
				req.reservedResources = merged
			}
			if ev.TargetKey != "" {
				req.targetKey = ev.TargetKey
			}
			if ev.DeployRef != "" {
				req.deployRef = ev.DeployRef
			}
			req.uncertain = &evCopy
		case EventTerminal:
			if req.enqueued && !req.claimed && !req.reserved && !req.started && req.uncertain == nil {
				if err := contract.ValidateTransition(req.queueState, ev.State, contract.TransitionOptions{}); err != nil {
					return nil, fmt.Errorf("reconcile request %q: %w", ev.RequestID, err)
				}
			} else if req.started && isPreClaimTerminalState(ev.State) {
				return nil, fmt.Errorf("reconcile request %q: %w", ev.RequestID, contract.ErrInvalidTransition)
			}
			if ev.TargetKey != "" {
				req.targetKey = ev.TargetKey
			}
			if ev.DeployRef != "" {
				req.deployRef = ev.DeployRef
			}
			req.terminal = &evCopy
		case EventOverride:
			if ev.TargetKey != "" {
				req.targetKey = ev.TargetKey
			}
			if ev.DeployRef != "" {
				req.deployRef = ev.DeployRef
			}
			req.terminal = &evCopy
		}
		req.seen = true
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

		wantCallers := sortedCallersFromMap(req.callers)
		meta := reqMetaWithCallers(req, wantCallers)
		reqRes, err := synthResources(req)
		if err != nil {
			return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, reqID, err)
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
			supLag := ev.SupersededBy != "" && snap.supersededBy != ev.SupersededBy
			callersLag, err := checkCallersLag(wantCallers, snap, reqID)
			if err != nil {
				return nil, err
			}
			if !snap.present || !snap.state.IsTerminal() || snap.state != ev.State || len(snap.resources) > 0 || refLag || supLag || callersLag {
				actions = append(actions, ReconcileAction{
					RequestID:         reqID,
					Kind:              ActionAdoptTerminal,
					TargetState:       ev.State,
					Outcome:           ev.Outcome,
					TargetKey:         wantTarget,
					DeployRef:         wantRef,
					SupersededBy:      ev.SupersededBy,
					LatchFailedDeploy: ev.LatchFailedDeploy,
					RequestMeta:       meta,
					Callers:           wantCallers,
					RequestResources:  reqRes,
					Resources:         []string{},
					Reason:            ev.Reason,
					UnresolvedPlans:   nonNilClone(ev.UnresolvedPlans),
					CreatedAt:         req.createdAt,
					FirstSeq:          req.firstSeq,
				})
			}
		case snap.present && snap.state.IsTerminal():
			return nil, fmt.Errorf("reconcile request %q: db row already terminal %q without wal terminal: %w", reqID, snap.state, contract.ErrInvalidTransition)
		case req.uncertain != nil:
			wantRes, err := mergeCanonicalResources(snap.resources, req.reservedResources)
			if err != nil {
				return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, reqID, err)
			}
			refLag := req.deployRef != "" && snap.deployRef != req.deployRef
			callersLag, err := checkCallersLag(wantCallers, snap, reqID)
			if err != nil {
				return nil, err
			}
			if !snap.present || snap.state != contract.StateUncertain || !slices.Equal(snap.resources, wantRes) || refLag || callersLag {
				actions = append(actions, ReconcileAction{
					RequestID:        reqID,
					Kind:             ActionMarkUncertain,
					TargetState:      contract.StateUncertain,
					Outcome:          contract.OutcomeUncertain,
					TargetKey:        req.targetKey,
					DeployRef:        req.deployRef,
					RequestMeta:      meta,
					Callers:          wantCallers,
					RequestResources: reqRes,
					Resources:        wantRes,
					Reason:           req.uncertain.Reason,
					CreatedAt:        req.createdAt,
					FirstSeq:         req.firstSeq,
				})
			}
		case req.started:
			wantRes, err := mergeCanonicalResources(snap.resources, req.reservedResources)
			if err != nil {
				return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, reqID, err)
			}
			refLag := req.deployRef != "" && snap.deployRef != req.deployRef
			callersLag, err := checkCallersLag(wantCallers, snap, reqID)
			if err != nil {
				return nil, err
			}
			if live {
				if snap.present && snap.state == contract.StateUncertain {
					if !slices.Equal(snap.resources, wantRes) || refLag || callersLag {
						actions = append(actions, ReconcileAction{
							RequestID:        reqID,
							Kind:             ActionMarkUncertain,
							TargetState:      contract.StateUncertain,
							Outcome:          contract.OutcomeUncertain,
							TargetKey:        req.targetKey,
							DeployRef:        req.deployRef,
							RequestMeta:      meta,
							Callers:          wantCallers,
							RequestResources: reqRes,
							Resources:        wantRes,
							Reason:           "live scope observed for uncertain db row",
							CreatedAt:        req.createdAt,
							FirstSeq:         req.firstSeq,
						})
					}
				} else if !snap.present || snap.state != contract.StateRunning || !slices.Equal(snap.resources, wantRes) || refLag || callersLag {
					actions = append(actions, ReconcileAction{
						RequestID:        reqID,
						Kind:             ActionReattachRunning,
						TargetState:      contract.StateRunning,
						TargetKey:        req.targetKey,
						DeployRef:        req.deployRef,
						RequestMeta:      meta,
						Callers:          wantCallers,
						RequestResources: reqRes,
						Resources:        wantRes,
						CreatedAt:        req.createdAt,
						FirstSeq:         req.firstSeq,
					})
				}
			} else if !snap.present || snap.state != contract.StateUncertain || !slices.Equal(snap.resources, wantRes) || refLag || callersLag {
				actions = append(actions, ReconcileAction{
					RequestID:        reqID,
					Kind:             ActionMarkUncertain,
					TargetState:      contract.StateUncertain,
					Outcome:          contract.OutcomeUncertain,
					TargetKey:        req.targetKey,
					DeployRef:        req.deployRef,
					RequestMeta:      meta,
					Callers:          wantCallers,
					RequestResources: reqRes,
					Resources:        wantRes,
					CreatedAt:        req.createdAt,
					FirstSeq:         req.firstSeq,
				})
			}
		case !req.claimed && !req.reserved && req.hasPreClaim:
			callersLag, err := checkCallersLag(wantCallers, snap, reqID)
			if err != nil {
				return nil, err
			}
			if live {
				if snap.present && snap.state == contract.StateUncertain && !callersLag {
					continue
				}
				reason := "live scope observed without start event"
				if snap.present && snap.state == contract.StateUncertain {
					reason = "wal callers ahead for uncertain db row"
				}
				actions = append(actions, ReconcileAction{
					RequestID:        reqID,
					Kind:             ActionMarkUncertain,
					TargetState:      contract.StateUncertain,
					Outcome:          contract.OutcomeUncertain,
					TargetKey:        req.targetKey,
					DeployRef:        req.deployRef,
					RequestMeta:      meta,
					Callers:          wantCallers,
					RequestResources: nonNilClone(req.enqueuedResources),
					Resources:        nonNilClone(snap.resources),
					Reason:           reason,
					CreatedAt:        req.createdAt,
					FirstSeq:         req.firstSeq,
				})
				continue
			}
			if snap.present && (snap.state == contract.StateRunning || snap.state == contract.StateUncertain || len(snap.resources) > 0) {
				if snap.state == contract.StateUncertain && !callersLag {
					continue
				}
				reason := "db row active or holds reservations without wal claim"
				if snap.state == contract.StateUncertain {
					reason = "wal callers ahead for uncertain db row"
				}
				actions = append(actions, ReconcileAction{
					RequestID:        reqID,
					Kind:             ActionMarkUncertain,
					TargetState:      contract.StateUncertain,
					Outcome:          contract.OutcomeUncertain,
					TargetKey:        req.targetKey,
					DeployRef:        req.deployRef,
					RequestMeta:      meta,
					Callers:          wantCallers,
					RequestResources: nonNilClone(req.enqueuedResources),
					Resources:        nonNilClone(snap.resources),
					Reason:           reason,
					CreatedAt:        req.createdAt,
					FirstSeq:         req.firstSeq,
				})
				continue
			}
			if !snap.present && !req.enqueued {
				return nil, fmt.Errorf("%w: pre-claim wal events without enqueue for missing db row %q", ErrInvalidEvent, reqID)
			}
			wantState := snap.state
			if req.enqueued {
				wantState = req.queueState
			} else if req.approved {
				wantState = contract.StateQueued
			}
			if snap.present && req.enqueued && wantState == contract.StateWaitingApproval && snap.state == contract.StateQueued {
				return nil, fmt.Errorf("reconcile request %q: db row already queued without wal approve: %w", reqID, contract.ErrInvalidTransition)
			}
			if !snap.present || snap.state != wantState || callersLag {
				actions = append(actions, ReconcileAction{
					RequestID:        reqID,
					Kind:             ActionSyncQueue,
					TargetState:      wantState,
					TargetKey:        req.targetKey,
					DeployRef:        req.deployRef,
					RequestMeta:      meta,
					Callers:          wantCallers,
					RequestResources: nonNilClone(req.enqueuedResources),
					Resources:        []string{},
					CreatedAt:        req.createdAt,
					FirstSeq:         req.firstSeq,
				})
			}
		default:
			wantRes, err := mergeCanonicalResources(snap.resources, req.reservedResources)
			if err != nil {
				return nil, fmt.Errorf("%w: request %q: %w", contract.ErrInvalidResource, reqID, err)
			}
			refLag := req.deployRef != "" && snap.deployRef != req.deployRef
			callersLag, err := checkCallersLag(wantCallers, snap, reqID)
			if err != nil {
				return nil, err
			}
			if !live && len(wantRes) == 0 && !(snap.present && snap.state == contract.StateUncertain) {
				if !snap.present || snap.state != contract.StateQueued || callersLag {
					actions = append(actions, ReconcileAction{
						RequestID:        reqID,
						Kind:             ActionReleaseUnstartedClaim,
						TargetState:      contract.StateQueued,
						TargetKey:        req.targetKey,
						DeployRef:        req.deployRef,
						RequestMeta:      meta,
						Callers:          wantCallers,
						RequestResources: reqRes,
						Resources:        []string{},
						CreatedAt:        req.createdAt,
						FirstSeq:         req.firstSeq,
					})
				}
			} else if !snap.present || snap.state != contract.StateUncertain || !slices.Equal(snap.resources, wantRes) || refLag || callersLag {
				reason := "live scope observed without start event"
				if !live {
					if snap.present && snap.state == contract.StateUncertain {
						reason = "wal claim cannot release uncertain db row"
					} else {
						reason = "pre-start reservation requires reconciliation"
					}
				}
				actions = append(actions, ReconcileAction{
					RequestID:        reqID,
					Kind:             ActionMarkUncertain,
					TargetState:      contract.StateUncertain,
					Outcome:          contract.OutcomeUncertain,
					TargetKey:        req.targetKey,
					DeployRef:        req.deployRef,
					RequestMeta:      meta,
					Callers:          wantCallers,
					RequestResources: reqRes,
					Resources:        wantRes,
					Reason:           reason,
					CreatedAt:        req.createdAt,
					FirstSeq:         req.firstSeq,
				})
			}
		}
	}

	slices.SortFunc(actions, func(a, b ReconcileAction) int {
		return cmp.Compare(a.RequestID, b.RequestID)
	})
	return actions, nil
}

// DBHold identifies an existing rollback-refusal hold row in the database.
type DBHold struct {
	TargetKey  string
	Ref        string
	Reason     string
	RequestID  string
	RecordedAt time.Time
}

// HoldState captures the latest WAL-folded rollback-refusal hold for one pair.
type HoldState struct {
	Held       bool
	Reason     string
	RequestID  string
	RecordedAt time.Time
}

// HoldAction describes one deterministic reconciliation step for failed_deploys.
type HoldAction struct {
	TargetKey  string
	DeployRef  string
	Hold       bool
	Reason     string
	RequestID  string
	RecordedAt time.Time
}

type holdKey struct {
	target string
	ref    string
}

type holdEntry struct {
	state        HoldState
	fromTerminal bool
}

// foldHolds replays rollback-refusal holds strictly in WAL event order:
// EventTerminal (with LatchFailedDeploy) and EventRecordHold set a hold, a
// later EventRecordHold supersedes an earlier terminal latch, and
// EventClearHold removes it. No pre-upgrade hold migration exists because in
// v0.1.0 and on main cmd/deploy-guard imports only internal/buildinfo and
// internal/ cannot be imported externally, so no released binary has ever
// written a WAL or database.
func foldHolds(events []Event) map[holdKey]HoldState {
	entries := make(map[holdKey]holdEntry)
	for _, ev := range events {
		switch ev.Kind {
		case EventTerminal:
			if !ev.LatchFailedDeploy || ev.TargetKey == "" || ev.DeployRef == "" {
				continue
			}
			k := holdKey{target: ev.TargetKey, ref: ev.DeployRef}
			if cur := entries[k]; !cur.state.Held {
				reason := ev.Reason
				if reason == "" {
					reason = "deploy finished with state " + string(ev.State)
				}
				entries[k] = holdEntry{
					state: HoldState{
						Held:       true,
						Reason:     reason,
						RequestID:  ev.RequestID,
						RecordedAt: ev.Time.UTC(),
					},
					fromTerminal: true,
				}
			}
		case EventRecordHold:
			k := holdKey{target: ev.TargetKey, ref: ev.DeployRef}
			if cur := entries[k]; !cur.state.Held || cur.fromTerminal {
				entries[k] = holdEntry{
					state: HoldState{
						Held:       true,
						Reason:     ev.Reason,
						RequestID:  ev.RequestID,
						RecordedAt: ev.Time.UTC(),
					},
				}
			}
		case EventClearHold:
			k := holdKey{target: ev.TargetKey, ref: ev.DeployRef}
			entries[k] = holdEntry{}
		}
	}
	out := make(map[holdKey]HoldState, len(entries))
	for k, e := range entries {
		out[k] = e.state
	}
	return out
}

// FoldHoldState returns the latest WAL hold state for (targetKey, ref) and
// whether any WAL event touched that pair.
func FoldHoldState(events []Event, targetKey, ref string) (state HoldState, seen bool) {
	h, ok := foldHolds(events)[holdKey{target: targetKey, ref: ref}]
	return h, ok
}

// PlanHoldReconciliation compares WAL-folded rollback-refusal holds (from
// EventTerminal with LatchFailedDeploy, EventRecordHold, and EventClearHold)
// against current DB rows, repairing both presence and metadata divergence.
// Pairs with no WAL events are left untouched.
func PlanHoldReconciliation(events []Event, dbHolds []DBHold) ([]HoldAction, error) {
	var prevSeq uint64
	for _, ev := range events {
		if err := validateEvent(ev, true); err != nil {
			return nil, err
		}
		if ev.Seq <= prevSeq {
			return nil, fmt.Errorf("%w: got %d after %d", ErrSequenceMismatch, ev.Seq, prevSeq)
		}
		prevSeq = ev.Seq
	}
	dbMap := make(map[holdKey]DBHold, len(dbHolds))
	for _, h := range dbHolds {
		if h.TargetKey == "" || !validOptionalText(h.TargetKey) || h.Ref == "" || !validOptionalText(h.Ref) {
			return nil, fmt.Errorf("%w: invalid db hold (%q, %q)", ErrInvalidEvent, h.TargetKey, h.Ref)
		}
		dbMap[holdKey{target: h.TargetKey, ref: h.Ref}] = h
	}

	folded := foldHolds(events)
	actions := make([]HoldAction, 0)
	for k, want := range folded {
		cur, have := dbMap[k]
		if want.Held {
			metaMismatch := !have ||
				cur.Reason != want.Reason ||
				cur.RequestID != want.RequestID ||
				!cur.RecordedAt.UTC().Equal(want.RecordedAt.UTC())
			if metaMismatch {
				actions = append(actions, HoldAction{
					TargetKey:  k.target,
					DeployRef:  k.ref,
					Hold:       true,
					Reason:     want.Reason,
					RequestID:  want.RequestID,
					RecordedAt: want.RecordedAt,
				})
			}
		} else if have {
			actions = append(actions, HoldAction{
				TargetKey: k.target,
				DeployRef: k.ref,
				Hold:      false,
			})
		}
	}
	slices.SortFunc(actions, func(a, b HoldAction) int {
		if c := cmp.Compare(a.TargetKey, b.TargetKey); c != 0 {
			return c
		}
		return cmp.Compare(a.DeployRef, b.DeployRef)
	})
	return actions, nil
}
