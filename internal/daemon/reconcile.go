package daemon

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/scope"
	"github.com/mikomiel/deploy-guard/internal/store"
)

// Reconcile aligns the store with the WAL and live scopes, reattaches live
// scopes, finalizes finished detached scopes without re-running or observing
// them, and attempts read-only observation for lost scopes.
func (c *Coordinator) Reconcile(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	epoch := c.currentHealthEpoch()
	live, err := c.backend.ListLive(ctx)
	if err != nil {
		c.markUnhealthy()
		return fmt.Errorf("list live scopes: %w", err)
	}
	if !c.healthEpochCurrent(epoch) {
		return errReconcileStale
	}
	var recErr error
	c.walMu.Lock()
	c.withStore(func(s *store.Store) {
		_, recErr = s.Reconcile(ctx, live, c.now())
	})
	c.walMu.Unlock()
	if recErr != nil {
		c.markUnhealthy()
		return fmt.Errorf("reconcile store: %w", recErr)
	}
	if !c.healthEpochCurrent(epoch) {
		return errReconcileStale
	}
	var (
		active  []store.Request
		listErr error
	)
	c.withStore(func(s *store.Store) {
		active, listErr = s.ListActive(ctx)
	})
	if listErr != nil {
		c.markUnhealthy()
		return fmt.Errorf("list active requests: %w", listErr)
	}
	if !c.healthEpochCurrent(epoch) {
		return errReconcileStale
	}

	activeSet := make(map[string]bool, len(active))
	reconcileDone := make(chan struct{})
	defer close(reconcileDone)
	var firstErr error
	for _, req := range active {
		if !c.healthEpochCurrent(epoch) {
			return errReconcileStale
		}
		activeSet[req.ID] = true
		if err := ctx.Err(); err != nil {
			c.markUnhealthy()
			return err
		}
		ls, ok := c.tryBeginReconcileOp(req.ID)
		if !ok {
			continue
		}
		if stale := func() bool {
			defer c.endLaunch(req.ID, ls)
			h, isLive, err := c.backend.Reattach(ctx, req.ID)
			if !c.healthEpochCurrent(epoch) {
				return true
			}
			if err != nil {
				if errors.Is(err, scope.ErrScopeNotFound) {
					if _, _, uErr := c.reconcileUncertain(ctx, req, true); uErr != nil && firstErr == nil {
						firstErr = uErr
					}
					return false
				}
				var uErr error
				if req.State == contract.StateRunning {
					_, uErr = c.markUncertainOrWAL(ctx, req, "reattach failed: "+trimReason(err.Error()))
				}
				reattachErr := fmt.Errorf("reattach %s: %w", req.ID, err)
				if uErr != nil {
					reattachErr = errors.Join(reattachErr, uErr)
				}
				if firstErr == nil {
					firstErr = reattachErr
				}
				c.emit(Event{
					Time:      c.now(),
					Kind:      EventUncertain,
					RequestID: req.ID,
					State:     req.State,
					Outcome:   req.Outcome,
					Detail:    "reattach failed",
					Err:       reattachErr.Error(),
				})
				return false
			}
			switch {
			case h != nil && isLive:
				c.startWatcher(c.runCtxOr(ctx), req, h, true, reconcileDone)
				c.emit(Event{
					Time:      c.now(),
					Kind:      EventReattached,
					RequestID: req.ID,
					State:     req.State,
					Detail:    "reattached live scope",
				})
			case h != nil && !isLive:
				res, waitErr := h.Wait(ctx)
				if !c.healthEpochCurrent(epoch) {
					return true
				}
				if _, fErr := c.finalizeRunResult(ctx, req, res, waitErr, true, true); fErr != nil && firstErr == nil {
					firstErr = fErr
				}
			default:
				if _, _, uErr := c.reconcileUncertain(ctx, req, true); uErr != nil && firstErr == nil {
					firstErr = uErr
				}
			}
			return false
		}(); stale {
			return errReconcileStale
		}
	}

	// Fail closed if any live scope belongs to a non-active request.
	for _, id := range slices.Sorted(maps.Keys(live)) {
		if !c.healthEpochCurrent(epoch) {
			return errReconcileStale
		}
		if !live[id] || activeSet[id] || c.inFlightForReconcile(id) {
			continue
		}
		_, stillLive, rErr := c.backend.Reattach(ctx, id)
		if !c.healthEpochCurrent(epoch) {
			return errReconcileStale
		}
		if rErr != nil && !errors.Is(rErr, scope.ErrScopeNotFound) {
			err := fmt.Errorf("reattach live scope %s not in active set: %w", id, rErr)
			if firstErr == nil {
				firstErr = err
			}
			c.emit(Event{
				Time:      c.now(),
				Kind:      EventUncertain,
				RequestID: id,
				Detail:    "failed to recheck live scope outside active set",
				Err:       err.Error(),
			})
			continue
		}
		if !stillLive {
			continue
		}
		var (
			req    store.Request
			getErr error
		)
		c.withStore(func(s *store.Store) {
			req, getErr = s.Get(ctx, id)
		})
		if !c.healthEpochCurrent(epoch) {
			return errReconcileStale
		}
		var err error
		if getErr != nil {
			err = fmt.Errorf("live scope %s missing from active set: %w", id, getErr)
		} else {
			err = fmt.Errorf("%w: live scope %s belongs to non-active request (state=%s)", contract.ErrInvalidTransition, id, req.State)
		}
		if firstErr == nil {
			firstErr = err
		}
		c.emit(Event{
			Time:      c.now(),
			Kind:      EventUncertain,
			RequestID: id,
			State:     req.State,
			Outcome:   req.Outcome,
			Detail:    "live scope observed for non-active request",
			Err:       err.Error(),
		})
	}

	if firstErr != nil {
		c.markUnhealthy()
		return firstErr
	}
	if !c.finishReconcile(epoch) {
		return errReconcileStale
	}
	c.emit(Event{
		Time:   c.now(),
		Kind:   EventReconciled,
		Detail: fmt.Sprintf("active=%d live=%d", len(active), len(live)),
	})
	return nil
}

// ReconcileUncertain runs read-only observation for a single running or
// uncertain request that has no active watcher, launch, or override.
func (c *Coordinator) ReconcileUncertain(ctx context.Context, id string) (store.Request, error) {
	ls, ok := c.beginUncertainOp(id)
	if !ok {
		return store.Request{}, fmt.Errorf("%w: request %s has an active watcher, launch, or override", contract.ErrInvalidTransition, id)
	}
	defer c.endLaunch(id, ls)
	var (
		req store.Request
		err error
	)
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		c.mu.Unlock()
		req, err = s.Get(ctx, id)
	})
	if err != nil {
		return store.Request{}, err
	}
	if req.State != contract.StateRunning && req.State != contract.StateUncertain {
		return store.Request{}, fmt.Errorf("%w: request %s is in state %s", contract.ErrInvalidTransition, id, req.State)
	}
	out, obsErr, storeErr := c.reconcileUncertain(ctx, req, false)
	if storeErr != nil {
		return out, storeErr
	}
	return out, obsErr
}

// reconcileUncertain returns (request, obsErr, storeErr) so Reconcile can
// stay healthy on inconclusive observations while failing closed on store or
// WAL write errors.
func (c *Coordinator) reconcileUncertain(ctx context.Context, req store.Request, insideReconcile bool) (store.Request, error, error) {
	if req.State == contract.StateRunning {
		updated, err := c.markUncertainOrWAL(ctx, req, "scope missing during reconcile")
		if err != nil {
			return req, nil, err
		}
		req = updated
	}
	if c.observer == nil {
		return req, nil, nil
	}
	out, obsErr, storeErr := c.observeUncertain(ctx, req, insideReconcile)
	return out, obsErr, storeErr
}

func (c *Coordinator) observeUncertain(ctx context.Context, req store.Request, insideReconcile bool) (store.Request, error, error) {
	obsReq := driver.Request{
		Protocol:  driver.ProtocolVersion,
		Verb:      driver.VerbObserve,
		RequestID: req.ID,
		Operation: req.Operation,
		Target:    req.TargetKey,
		Resources: req.Resources,
		ScopeID:   req.ID,
	}
	if strings.HasPrefix(req.CallerID, "trigger:plan:") && req.DeployRef != "" {
		var (
			plan  store.SavedPlan
			found bool
			pErr  error
		)
		c.walMu.Lock()
		c.withStore(func(s *store.Store) {
			if !insideReconcile {
				c.mu.Lock()
				if c.needsReconcile || !c.healthy {
					c.mu.Unlock()
					pErr = errReconcileStale
					return
				}
				c.mu.Unlock()
			}
			plan, found, pErr = s.GetPlan(ctx, req.TargetKey, req.DeployRef)
		})
		c.walMu.Unlock()
		if pErr != nil {
			return req, nil, pErr
		}
		if found {
			if cp, cErr := store.CanonicalPlan(plan.Pins, plan.Stages, plan.Resources); cErr == nil {
				obsReq.Params = map[string]jsontext.Value{"planned_stages": jsontext.Value(cp.StagesJSON)}
			}
		}
	}
	obs, err := c.observer.Observe(ctx, obsReq)
	if err != nil {
		c.emit(Event{
			Time:      c.now(),
			Kind:      EventUncertain,
			RequestID: req.ID,
			State:     req.State,
			Outcome:   req.Outcome,
			Detail:    "observe failed; keeping uncertain",
			Err:       err.Error(),
		})
		return req, err, nil
	}
	if vErr := obs.ValidateFor(obsReq); vErr != nil {
		c.emit(Event{
			Time:       c.now(),
			Kind:       EventUncertain,
			RequestID:  req.ID,
			State:      req.State,
			Outcome:    req.Outcome,
			Contention: obs.Contention,
			Detail:     "invalid observe response; keeping uncertain",
			Err:        vErr.Error(),
		})
		return req, nil, nil
	}
	if obs.Outcome != contract.OutcomeOK || obs.Observed == nil || obs.Observed.Alive || !obs.Observed.ChildrenExited {
		c.emit(Event{
			Time:       c.now(),
			Kind:       EventUncertain,
			RequestID:  req.ID,
			State:      req.State,
			Outcome:    req.Outcome,
			Contention: obs.Contention,
			Detail:     "observation inconclusive; keeping uncertain",
			Reason:     trimReason(obs.Summary),
		})
		return req, nil, nil
	}

	plans := canonicalPlans(obs.UnresolvedPlans)
	if plansExceedLimit(plans) {
		c.emit(Event{
			Time:       c.now(),
			Kind:       EventUncertain,
			RequestID:  req.ID,
			State:      req.State,
			Outcome:    req.Outcome,
			Contention: obs.Contention,
			Detail:     fmt.Sprintf("unresolved_plans exceeds %d-byte limit; keeping uncertain", maxPlansJSONBytes),
		})
		return req, nil, nil
	}

	reportedEff := obs.State
	if reportedEff == "" {
		reportedEff = obs.Observed.State
	}
	eff := reportedEff
	if eff == contract.StateSucceeded && len(plans) > 0 {
		eff = contract.StatePartial
	}
	if eff != contract.StateSucceeded && eff != contract.StatePartial && eff != contract.StateFailed {
		c.emit(Event{
			Time:       c.now(),
			Kind:       EventUncertain,
			RequestID:  req.ID,
			State:      req.State,
			Outcome:    req.Outcome,
			Contention: obs.Contention,
			Detail:     fmt.Sprintf("observed non-terminal state %q; keeping uncertain", eff),
		})
		return req, nil, nil
	}

	if strings.HasPrefix(req.CallerID, "trigger:plan:") {
		verifyState := eff
		if reportedEff == contract.StateSucceeded {
			verifyState = contract.StateSucceeded
		}
		mismatch, vErr := c.verifyPlannedStages(ctx, req, &obs, verifyState, insideReconcile)
		if vErr != nil {
			return req, nil, vErr
		}
		if mismatch != "" {
			c.emit(Event{
				Time:       c.now(),
				Kind:       EventUncertain,
				RequestID:  req.ID,
				State:      req.State,
				Outcome:    req.Outcome,
				Contention: obs.Contention,
				Detail:     mismatch + "; keeping uncertain",
				Reason:     trimReason(obs.Summary),
			})
			return req, nil, nil
		}
	}

	reason := trimReason(obs.Summary)
	if reason == "" {
		reason = trimReason(obs.Observed.Detail)
	}
	done, storeErr := c.completeOrWAL(ctx, req, eff, contract.OutcomeOK, reason, plans, obs.Contention, trimReason(obs.Summary), true, true)
	if storeErr != nil {
		return req, nil, storeErr
	}
	return done, nil, nil
}
