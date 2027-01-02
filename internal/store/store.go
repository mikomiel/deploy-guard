package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

const maxMetaTextBytes = 4096

var (
	ErrNotFound            = errors.New("not found")
	ErrInvalidRequest      = errors.New("invalid request")
	ErrIdempotencyConflict = errors.New("idempotency conflict")
	ErrCannotCancel        = errors.New("request cannot be canceled")
)

const requestColumns = `id, created_seq, caller_id, idempotency_key, class, priority, operation, target_key, join_key, caller_deploy_ref, deploy_ref, resources_json, state, outcome, not_before, reason, superseded_by, unresolved_plans_json, created_at, updated_at`

// EnqueueInput describes a request to insert, replay, or join in the queue.
type EnqueueInput struct {
	CallerID       string
	IdempotencyKey string
	Operation      string
	TargetKey      string
	JoinKey        string
	DeployRef      string
	Class          contract.RequestClass
	Resources      []string
	NeedsApproval  bool
	NotBefore      time.Time
	Now            time.Time
	// Decision, when non-nil, is inserted atomically with the new request row
	// (only when neither replayed nor joined) so enqueue audit cannot be lost.
	Decision *DecisionRecord
}

// Request represents a persisted deploy-queue entry.
type Request struct {
	ID              string
	CreatedSeq      uint64
	CallerID        string
	IdempotencyKey  string
	Class           contract.RequestClass
	Priority        int
	Operation       string
	TargetKey       string
	JoinKey         string
	CallerDeployRef string
	DeployRef       string
	Resources       []string
	State           contract.RequestState
	Outcome         contract.Outcome
	NotBefore       time.Time
	Reason          string
	SupersededBy    string
	UnresolvedPlans []string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// EnqueueResult reports the persisted request and whether it reused or joined
// an existing entry.
type EnqueueResult struct {
	Request Request
	Reused  bool
	Joined  bool
}

// CancelResult reports the outcome of canceling one caller's association with
// a request.
type CancelResult struct {
	Request         Request
	CallerOutcome   contract.Outcome
	RequestCanceled bool
}

// FailedDeploy records a target ref held by the rollback refusal latch.
type FailedDeploy struct {
	TargetKey  string
	Ref        string
	Reason     string
	RequestID  string
	RecordedAt time.Time
}

// Enqueue validates and durably records a request, handling idempotent replay
// and joining onto an existing queued request with matching attributes.
func (s *Store) Enqueue(ctx context.Context, in EnqueueInput) (EnqueueResult, error) {
	if err := requireNonEmptyTrimmed("caller_id", in.CallerID); err != nil {
		return EnqueueResult{}, err
	}
	if err := validateOptionalText("caller_id", in.CallerID); err != nil {
		return EnqueueResult{}, err
	}
	if in.Decision != nil {
		if err := validateDecisionRecord(*in.Decision); err != nil {
			return EnqueueResult{}, err
		}
	}
	if err := requireNonEmptyTrimmed("idempotency_key", in.IdempotencyKey); err != nil {
		return EnqueueResult{}, err
	}
	if err := validateOptionalText("idempotency_key", in.IdempotencyKey); err != nil {
		return EnqueueResult{}, err
	}
	if err := requireNonEmptyTrimmed("operation", in.Operation); err != nil {
		return EnqueueResult{}, err
	}
	if err := validateOptionalText("operation", in.Operation); err != nil {
		return EnqueueResult{}, err
	}
	if err := requireNonEmptyTrimmed("target_key", in.TargetKey); err != nil {
		return EnqueueResult{}, err
	}
	if err := validateOptionalText("target_key", in.TargetKey); err != nil {
		return EnqueueResult{}, err
	}
	if err := validateOptionalText("join_key", in.JoinKey); err != nil {
		return EnqueueResult{}, err
	}
	if err := validateOptionalText("deploy_ref", in.DeployRef); err != nil {
		return EnqueueResult{}, err
	}
	priority, err := in.Class.Priority()
	if err != nil {
		return EnqueueResult{}, err
	}
	canon, err := contract.CanonicalResources(in.Resources...)
	if err != nil {
		return EnqueueResult{}, err
	}
	resBytes, err := jsonv2.Marshal(canon, jsonv2.Deterministic(true))
	if err != nil {
		return EnqueueResult{}, fmt.Errorf("marshal resources: %w", err)
	}
	resJSON := string(resBytes)
	now := normalizeNow(in.Now)
	nowStr := now.Format(fixedTimeLayout)
	notBefore := normalizeOptionalTime(in.NotBefore)
	notBeforeStr := formatOptionalTime(notBefore)

	var result EnqueueResult
	err = s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var fold map[string]*walSummary
		var byCaller map[callerKey]string
		if s.wal != nil {
			fold, byCaller = foldWALWithCallers(s.wal.Events())
		}
		var existingID string
		lookupErr := tx.QueryRowContext(
			ctx,
			s.rebind("SELECT request_id FROM request_callers WHERE caller_id = ? AND idempotency_key = ?"),
			in.CallerID,
			in.IdempotencyKey,
		).Scan(&existingID)
		if lookupErr == nil {
			req, getErr := s.getRequestTx(ctx, tx, existingID)
			if getErr != nil {
				return getErr
			}
			if s.wal != nil {
				if walID, ok := byCaller[callerKey{in.CallerID, in.IdempotencyKey}]; ok && walID != existingID {
					return recErr("wal caller (%s, %s) bound to %s", in.CallerID, in.IdempotencyKey, walID)
				}
				if st := fold[existingID]; st != nil {
					if (st.terminal && !req.State.IsTerminal()) ||
						(st.approved && req.State == contract.StateWaitingApproval) ||
						((st.reserved || st.started || st.uncertain) && (req.State == contract.StateQueued || req.State == contract.StateWaitingApproval)) ||
						(st.uncertain && !st.terminal && req.State != contract.StateUncertain) {
						return recErr("wal ahead for %s", existingID)
					}
				}
			}
			if req.Class != in.Class ||
				req.Operation != in.Operation ||
				req.TargetKey != in.TargetKey ||
				req.JoinKey != in.JoinKey ||
				req.CallerDeployRef != in.DeployRef ||
				!slices.Equal(req.Resources, canon) {
				return fmt.Errorf("%w: caller %q key %q already bound to request %s with different payload",
					ErrIdempotencyConflict, in.CallerID, in.IdempotencyKey, existingID)
			}
			result = EnqueueResult{Request: req, Reused: true}
			return nil
		}
		if !errors.Is(lookupErr, sql.ErrNoRows) {
			return fmt.Errorf("lookup caller: %w", lookupErr)
		}
		if s.wal != nil {
			if walID, ok := byCaller[callerKey{in.CallerID, in.IdempotencyKey}]; ok {
				return recErr("wal caller (%s, %s) ahead for %s", in.CallerID, in.IdempotencyKey, walID)
			}
		}

		if in.JoinKey != "" && !in.NeedsApproval {
			var joinID string
			seenCand := map[string]bool{}
			if err := s.queryTx(
				ctx,
				tx,
				`SELECT id FROM requests
					WHERE join_key = ? AND state = ? AND class = ? AND operation = ? AND target_key = ? AND caller_deploy_ref = ? AND resources_json = ?
					ORDER BY created_seq ASC`,
				[]any{
					in.JoinKey,
					string(contract.StateQueued),
					string(in.Class),
					in.Operation,
					in.TargetKey,
					in.DeployRef,
					resJSON,
				},
				func(r *sql.Rows) error {
					var candID string
					if err := r.Scan(&candID); err != nil {
						return err
					}
					seenCand[candID] = true
					st := fold[candID]
					if st != nil && (st.terminal || st.reserved || st.started || st.uncertain) {
						return recErr("wal ahead for join candidate %s", candID)
					}
					// Never join onto a queued request whose claim already reached the WAL,
					// or its Claim Event.RequestMeta snapshot would omit this caller.
					if joinID == "" && (st == nil || !st.claimed) {
						joinID = candID
					}
					return nil
				},
			); err != nil {
				return fmt.Errorf("lookup joinable request: %w", err)
			}
			if joinID == "" && s.wal != nil {
				for id, st := range fold {
					if seenCand[id] || !st.enqueued || st.terminal || st.claimed || st.reserved || st.started || st.uncertain {
						continue
					}
					if st.queueState == contract.StateQueued &&
						st.joinKey == in.JoinKey &&
						st.class == in.Class &&
						st.operation == in.Operation &&
						st.targetKey == in.TargetKey &&
						st.callerDeployRef == in.DeployRef &&
						slices.Equal(st.enqueuedResources, canon) {
						return recErr("wal joinable request %s ahead of db", id)
					}
				}
			}
			if joinID != "" {
				if s.wal != nil {
					if _, err := s.wal.Append(ctx, wal.Event{
						Time:      now,
						Kind:      wal.EventJoin,
						RequestID: joinID,
						Caller: &wal.CallerRecord{
							CallerID:       in.CallerID,
							IdempotencyKey: in.IdempotencyKey,
						},
					}); err != nil {
						return err
					}
				}
				if err := s.insertCallerTx(ctx, tx, joinID, in.CallerID, in.IdempotencyKey, nowStr); err != nil {
					return err
				}
				req, getErr := s.getRequestTx(ctx, tx, joinID)
				if getErr != nil {
					return getErr
				}
				result = EnqueueResult{Request: req, Joined: true}
				return nil
			}
		}

		var nextSeq int64
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(created_seq), 0) + 1 FROM requests").Scan(&nextSeq); err != nil {
			return fmt.Errorf("allocate created_seq: %w", err)
		}
		id, err := newRequestID()
		if err != nil {
			return err
		}
		state := contract.StateQueued
		if in.NeedsApproval {
			state = contract.StateWaitingApproval
		}
		var enqWALSeq int64
		if s.wal != nil {
			var walDec *wal.DecisionPayload
			if in.Decision != nil {
				drec := *in.Decision
				if drec.Reason == "" {
					drec.Reason = "enqueued request " + id
				}
				walDec = &wal.DecisionPayload{
					Mode:     drec.Mode,
					Pins:     maps.Clone(drec.Pins),
					Decision: drec.Decision,
					Reason:   drec.Reason,
				}
			}
			enqEv, err := s.wal.Append(ctx, wal.Event{
				Time:      now,
				Kind:      wal.EventEnqueue,
				RequestID: id,
				State:     state,
				Resources: canon,
				RequestMeta: &wal.RequestMetadata{
					CallerID:        in.CallerID,
					IdempotencyKey:  in.IdempotencyKey,
					Class:           in.Class,
					Operation:       in.Operation,
					TargetKey:       in.TargetKey,
					JoinKey:         in.JoinKey,
					CallerDeployRef: in.DeployRef,
					NotBefore:       notBefore,
					Decision:        walDec,
				},
			})
			if err != nil {
				return err
			}
			enqWALSeq = int64(enqEv.Seq)
		}
		_, err = tx.ExecContext(
			ctx,
			s.rebind(`INSERT INTO requests (
				id, created_seq, caller_id, idempotency_key, class, priority, operation, target_key,
				join_key, caller_deploy_ref, deploy_ref, resources_json, state, outcome, not_before, reason, superseded_by,
				unresolved_plans_json, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, '', '', '[]', ?, ?)`),
			id, nextSeq, in.CallerID, in.IdempotencyKey, string(in.Class), priority, in.Operation, in.TargetKey,
			in.JoinKey, in.DeployRef, in.DeployRef, resJSON, string(state), notBeforeStr, nowStr, nowStr,
		)
		if err != nil {
			return fmt.Errorf("insert request: %w", err)
		}
		if err := s.insertCallerTx(ctx, tx, id, in.CallerID, in.IdempotencyKey, nowStr); err != nil {
			return err
		}
		if in.Decision != nil {
			drec := *in.Decision
			if drec.Time.IsZero() {
				drec.Time = now
			}
			if drec.Reason == "" {
				drec.Reason = "enqueued request " + id
			}
			if err := s.insertDecisionWithSeqTx(ctx, tx, enqWALSeq, drec); err != nil {
				return err
			}
		}
		result = EnqueueResult{
			Request: Request{
				ID:              id,
				CreatedSeq:      uint64(nextSeq),
				CallerID:        in.CallerID,
				IdempotencyKey:  in.IdempotencyKey,
				Class:           in.Class,
				Priority:        priority,
				Operation:       in.Operation,
				TargetKey:       in.TargetKey,
				JoinKey:         in.JoinKey,
				CallerDeployRef: in.DeployRef,
				DeployRef:       in.DeployRef,
				Resources:       slices.Clone(canon),
				State:           state,
				NotBefore:       notBefore,
				UnresolvedPlans: []string{},
				CreatedAt:       now,
				UpdatedAt:       now,
			},
		}
		return nil
	})
	if err != nil {
		return EnqueueResult{}, err
	}
	return result, nil
}

// Get returns a single persisted request or ErrNotFound.
func (s *Store) Get(ctx context.Context, requestID string) (Request, error) {
	row := s.db.QueryRowContext(ctx, s.rebind("SELECT "+requestColumns+" FROM requests WHERE id = ?"), requestID)
	req, err := scanRequest(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return Request{}, fmt.Errorf("%w: request %s", ErrNotFound, requestID)
	}
	if err != nil {
		return Request{}, fmt.Errorf("get request %s: %w", requestID, err)
	}
	return req, nil
}

// ListQueue returns waiting_approval and queued requests ordered by priority
// ascending, then created_seq ascending.
func (s *Store) ListQueue(ctx context.Context) (out []Request, err error) {
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind("SELECT "+requestColumns+" FROM requests WHERE state IN (?, ?) ORDER BY priority ASC, created_seq ASC"),
		string(contract.StateWaitingApproval),
		string(contract.StateQueued),
	)
	if err != nil {
		return nil, fmt.Errorf("list queue: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close queue rows: %w", closeErr))
		}
	}()

	out = make([]Request, 0)
	for rows.Next() {
		req, scanErr := scanRequest(rows.Scan)
		if scanErr != nil {
			return nil, fmt.Errorf("scan queue request: %w", scanErr)
		}
		out = append(out, req)
	}
	if iterErr := rows.Err(); iterErr != nil {
		return nil, fmt.Errorf("iterate queue rows: %w", iterErr)
	}
	return out, nil
}

// ListQueueForCaller returns waiting_approval and queued requests linked to a
// non-canceled request_callers association for callerID.
func (s *Store) ListQueueForCaller(ctx context.Context, callerID string) ([]Request, error) {
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind(`SELECT `+requestColumns+` FROM requests
			WHERE state IN (?, ?)
			AND EXISTS (SELECT 1 FROM request_callers rc WHERE rc.request_id = requests.id AND rc.caller_id = ? AND rc.canceled = 0)
			ORDER BY priority ASC, created_seq ASC`),
		string(contract.StateWaitingApproval),
		string(contract.StateQueued),
		callerID,
	)
	if err != nil {
		return nil, fmt.Errorf("list queue for caller: %w", err)
	}
	return scanRequestRows(rows)
}

// ListActiveForCaller returns running and uncertain requests linked to a
// non-canceled request_callers association for callerID.
func (s *Store) ListActiveForCaller(ctx context.Context, callerID string) ([]Request, error) {
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind(`SELECT `+requestColumns+` FROM requests
			WHERE state IN (?, ?)
			AND EXISTS (SELECT 1 FROM request_callers rc WHERE rc.request_id = requests.id AND rc.caller_id = ? AND rc.canceled = 0)
			ORDER BY created_seq ASC`),
		string(contract.StateRunning),
		string(contract.StateUncertain),
		callerID,
	)
	if err != nil {
		return nil, fmt.Errorf("list active for caller: %w", err)
	}
	return scanRequestRows(rows)
}

func scanRequestRows(rows *sql.Rows) ([]Request, error) {
	defer func() { _ = rows.Close() }()
	out := make([]Request, 0)
	for rows.Next() {
		req, err := scanRequest(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, req)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ListUnresolvedPartialsSinceLastSuccess returns partial or unresolved-plan
// requests for targetKey created after the target's latest succeeded request,
// so delivery projections retain WHY-018 partial evidence across retries.
func (s *Store) ListUnresolvedPartialsSinceLastSuccess(ctx context.Context, targetKey string) ([]Request, error) {
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind(`SELECT `+requestColumns+` FROM requests
			WHERE target_key = ?
			AND (state = ? OR unresolved_plans_json != '[]')
			AND created_seq > COALESCE((SELECT MAX(created_seq) FROM requests WHERE target_key = ? AND state = ? AND class = ?), 0)
			ORDER BY created_seq DESC`),
		targetKey,
		string(contract.StatePartial),
		targetKey,
		string(contract.StateSucceeded),
		string(contract.ClassDeploy),
	)
	if err != nil {
		return nil, fmt.Errorf("list unresolved partials for %s: %w", targetKey, err)
	}
	return scanRequestRows(rows)
}

// ListActive returns running and uncertain requests ordered by created_seq
// ascending.
func (s *Store) ListActive(ctx context.Context) ([]Request, error) {
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind("SELECT "+requestColumns+" FROM requests WHERE state IN (?, ?) ORDER BY created_seq ASC"),
		string(contract.StateRunning),
		string(contract.StateUncertain),
	)
	out := make([]Request, 0)
	if err := scanRows(rows, err, func(r *sql.Rows) error {
		req, scanErr := scanRequest(r.Scan)
		if scanErr != nil {
			return fmt.Errorf("scan active request: %w", scanErr)
		}
		out = append(out, req)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list active: %w", err)
	}
	return out, nil
}

// Approve transitions a waiting_approval request to queued.
func (s *Store) Approve(ctx context.Context, requestID string, now time.Time) (Request, error) {
	normNow := normalizeNow(now)
	nowStr := normNow.Format(fixedTimeLayout)
	var req Request
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var getErr error
		req, getErr = s.getRequestTx(ctx, tx, requestID)
		if getErr != nil {
			if errors.Is(getErr, ErrNotFound) && s.wal != nil && s.foldWAL()[requestID] != nil {
				return recErr("wal ahead for missing request %s", requestID)
			}
			return getErr
		}
		if err := contract.ValidateTransition(req.State, contract.StateQueued, contract.TransitionOptions{}); err != nil {
			return err
		}
		if s.wal != nil {
			st := s.foldWAL()[requestID]
			if st != nil && (st.approved || st.claimed || st.reserved || st.started || st.uncertain || st.terminal) {
				return recErr("wal ahead for %s", requestID)
			}
			if st != nil && st.enqueued && st.initialState != contract.StateWaitingApproval {
				return recErr("wal enqueue state ahead for %s", requestID)
			}
			if _, err := s.wal.Append(ctx, wal.Event{
				Time:      normNow,
				Kind:      wal.EventApprove,
				RequestID: requestID,
			}); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(
			ctx,
			s.rebind("UPDATE requests SET state = ?, updated_at = ? WHERE id = ?"),
			string(contract.StateQueued),
			nowStr,
			requestID,
		); err != nil {
			return fmt.Errorf("approve request %s: %w", requestID, err)
		}
		req.State = contract.StateQueued
		req.UpdatedAt = normNow
		return nil
	})
	if err != nil {
		return Request{}, err
	}
	return req, nil
}

// CancelCaller marks one caller canceled on a waiting_approval or queued
// request and cancels the request once no active callers remain.
func (s *Store) CancelCaller(ctx context.Context, requestID, callerID, idempotencyKey string, now time.Time) (CancelResult, error) {
	if err := requireNonEmptyTrimmed("request_id", requestID); err != nil {
		return CancelResult{}, err
	}
	if err := requireNonEmptyTrimmed("caller_id", callerID); err != nil {
		return CancelResult{}, err
	}
	if err := validateOptionalText("caller_id", callerID); err != nil {
		return CancelResult{}, err
	}
	if err := requireNonEmptyTrimmed("idempotency_key", idempotencyKey); err != nil {
		return CancelResult{}, err
	}
	if err := validateOptionalText("idempotency_key", idempotencyKey); err != nil {
		return CancelResult{}, err
	}
	normNow := normalizeNow(now)
	nowStr := normNow.Format(fixedTimeLayout)

	var res CancelResult
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var st *walSummary
		if s.wal != nil {
			st = s.foldWAL()[requestID]
		}
		req, getErr := s.getRequestTx(ctx, tx, requestID)
		if getErr != nil {
			if errors.Is(getErr, ErrNotFound) && st != nil {
				return recErr("wal ahead for missing request %s", requestID)
			}
			return getErr
		}
		if req.State != contract.StateWaitingApproval && req.State != contract.StateQueued {
			return fmt.Errorf("%w: request %s is in state %s", ErrCannotCancel, requestID, req.State)
		}
		if st != nil && (st.claimed || st.reserved || st.started || st.uncertain || st.terminal) {
			return recErr("wal ahead for %s", requestID)
		}

		var canceled int
		err := tx.QueryRowContext(
			ctx,
			s.rebind("SELECT canceled FROM request_callers WHERE request_id = ? AND caller_id = ? AND idempotency_key = ?"),
			requestID, callerID, idempotencyKey,
		).Scan(&canceled)
		if errors.Is(err, sql.ErrNoRows) {
			if st != nil {
				if _, inWAL := st.callers[callerKey{callerID, idempotencyKey}]; inWAL {
					return recErr("wal caller (%s, %s) ahead for %s", callerID, idempotencyKey, requestID)
				}
			}
			return fmt.Errorf("%w: caller (%s, %s) on request %s", ErrNotFound, callerID, idempotencyKey, requestID)
		}
		if err != nil {
			return fmt.Errorf("lookup caller for cancel: %w", err)
		}
		if err := s.checkWALCallersMatchDB(ctx, tx, requestID, st); err != nil {
			return err
		}

		var activeCount int64
		if err := tx.QueryRowContext(
			ctx,
			s.rebind("SELECT COUNT(*) FROM request_callers WHERE request_id = ? AND canceled = 0"),
			requestID,
		).Scan(&activeCount); err != nil {
			return fmt.Errorf("count active callers: %w", err)
		}
		if canceled == 1 && activeCount > 0 {
			res = CancelResult{
				Request:         req,
				CallerOutcome:   contract.OutcomeCanceled,
				RequestCanceled: false,
			}
			return nil
		}

		willCancelRequest := (canceled == 0 && activeCount == 1) || (canceled == 1 && activeCount == 0)
		if willCancelRequest {
			if err := contract.ValidateTransition(req.State, contract.StateCanceled, contract.TransitionOptions{}); err != nil {
				return err
			}
		}
		if s.wal != nil {
			ev := wal.Event{
				Time:      normNow,
				Kind:      wal.EventCancelCaller,
				RequestID: requestID,
				Caller: &wal.CallerRecord{
					CallerID:       callerID,
					IdempotencyKey: idempotencyKey,
				},
			}
			if willCancelRequest {
				ev.State = contract.StateCanceled
				ev.Outcome = contract.OutcomeCanceled
			}
			if _, err := s.wal.Append(ctx, ev); err != nil {
				return err
			}
		}

		if canceled == 0 {
			if _, err := tx.ExecContext(
				ctx,
				s.rebind("UPDATE request_callers SET canceled = 1 WHERE request_id = ? AND caller_id = ? AND idempotency_key = ?"),
				requestID, callerID, idempotencyKey,
			); err != nil {
				return fmt.Errorf("mark caller canceled: %w", err)
			}
		}
		if !willCancelRequest {
			res = CancelResult{
				Request:         req,
				CallerOutcome:   contract.OutcomeCanceled,
				RequestCanceled: false,
			}
			return nil
		}
		if _, err := tx.ExecContext(
			ctx,
			s.rebind("UPDATE requests SET state = ?, outcome = ?, updated_at = ? WHERE id = ?"),
			string(contract.StateCanceled),
			string(contract.OutcomeCanceled),
			nowStr,
			requestID,
		); err != nil {
			return fmt.Errorf("cancel request %s: %w", requestID, err)
		}
		req.State = contract.StateCanceled
		req.Outcome = contract.OutcomeCanceled
		req.UpdatedAt = normNow
		res = CancelResult{
			Request:         req,
			CallerOutcome:   contract.OutcomeCanceled,
			RequestCanceled: true,
		}
		return nil
	})
	if err != nil {
		return CancelResult{}, err
	}
	return res, nil
}

// SetDeployRef durably records ref on a running request before execution
// begins without altering caller_deploy_ref. It is idempotent for the same ref
// and rejects conflicting refs.
func (s *Store) SetDeployRef(ctx context.Context, requestID, ref string, now time.Time) (Request, error) {
	if err := requireNonEmptyTrimmed("request_id", requestID); err != nil {
		return Request{}, err
	}
	if err := requireNonEmptyTrimmed("deploy_ref", ref); err != nil {
		return Request{}, err
	}
	if err := validateOptionalText("deploy_ref", ref); err != nil {
		return Request{}, err
	}
	normNow := normalizeNow(now)
	nowStr := normNow.Format(fixedTimeLayout)
	var req Request
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var getErr error
		req, getErr = s.getRequestTx(ctx, tx, requestID)
		if getErr != nil {
			return getErr
		}
		if req.State != contract.StateRunning {
			return fmt.Errorf("%w: set deploy_ref on %s in %s", contract.ErrInvalidTransition, requestID, req.State)
		}
		if req.DeployRef == ref {
			return nil
		}
		if req.DeployRef != "" {
			return fmt.Errorf("%w: deploy_ref already set for %s", ErrInvalidRequest, requestID)
		}
		if s.wal != nil {
			st := s.foldWAL()[requestID]
			if st == nil || !st.claimed || st.started || st.uncertain || st.terminal {
				return recErr("set deploy_ref requires pre-start claimed wal state for %s", requestID)
			}
			if _, err := s.wal.Append(ctx, wal.Event{
				Time:      normNow,
				Kind:      wal.EventReserve,
				RequestID: requestID,
				Resources: req.Resources,
				TargetKey: req.TargetKey,
				DeployRef: ref,
			}); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(
			ctx,
			s.rebind("UPDATE requests SET deploy_ref = ?, updated_at = ? WHERE id = ?"),
			ref, nowStr, requestID,
		); err != nil {
			return fmt.Errorf("set deploy_ref for %s: %w", requestID, err)
		}
		req.DeployRef = ref
		req.UpdatedAt = normNow
		return nil
	})
	if err != nil {
		return Request{}, err
	}
	return req, nil
}

// RecordFailedDeploy records a rollback refusal hold for (targetKey, ref),
// preserving an existing non-terminal hold on the same pair and all other refs.
// When a WAL is attached, EventRecordHold is persisted before the DB write, and
// a new explicit hold supersedes an earlier terminal-latch hold.
func (s *Store) RecordFailedDeploy(ctx context.Context, targetKey, ref, reason, requestID string, now time.Time) error {
	if err := requireNonEmptyTrimmed("target_key", targetKey); err != nil {
		return err
	}
	if err := validateOptionalText("target_key", targetKey); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("ref", ref); err != nil {
		return err
	}
	if err := validateOptionalText("ref", ref); err != nil {
		return err
	}
	if err := validateOptionalText("request_id", requestID); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("reason", reason); err != nil {
		return err
	}
	if strings.TrimSpace(reason) != reason {
		return fmt.Errorf("%w: reason has surrounding whitespace", ErrInvalidRequest)
	}
	normNow := normalizeNow(now)
	nowStr := normNow.Format(fixedTimeLayout)
	return s.withWriteTx(ctx, func(tx *sql.Tx) error {
		cur, exists, err := s.getHoldTx(ctx, tx, targetKey, ref)
		if err != nil {
			return err
		}
		supersedeTerminal := false
		if s.wal != nil {
			want, seen := wal.FoldHoldState(s.wal.Events(), targetKey, ref)
			if err := checkHoldMatchesWALState(targetKey, ref, want, seen, cur, exists); err != nil {
				return err
			}
			supersedeTerminal = exists && seen && want.Held && want.FromTerminal
		}
		if exists && !supersedeTerminal {
			return nil
		}
		if s.wal != nil {
			if _, err := s.wal.Append(ctx, wal.Event{
				Time:      normNow,
				Kind:      wal.EventRecordHold,
				RequestID: requestID,
				TargetKey: targetKey,
				DeployRef: ref,
				Reason:    reason,
			}); err != nil {
				return err
			}
		}
		if supersedeTerminal {
			_, err = tx.ExecContext(
				ctx,
				s.rebind(`UPDATE failed_deploys SET reason = ?, request_id = ?, recorded_at = ?
					WHERE target_key = ? AND ref = ?`),
				reason, requestID, nowStr, targetKey, ref,
			)
		} else {
			_, err = tx.ExecContext(
				ctx,
				s.rebind(`INSERT INTO failed_deploys (target_key, ref, reason, request_id, recorded_at)
					VALUES (?, ?, ?, ?, ?) ON CONFLICT (target_key, ref) DO NOTHING`),
				targetKey, ref, reason, requestID, nowStr,
			)
		}
		if err != nil {
			return fmt.Errorf("record failed deploy: %w", err)
		}
		return nil
	})
}

// IsFailedDeployHeld reports whether (targetKey, ref) is currently held.
func (s *Store) IsFailedDeployHeld(ctx context.Context, targetKey, ref string) (bool, error) {
	var held int
	err := s.db.QueryRowContext(
		ctx,
		s.rebind("SELECT 1 FROM failed_deploys WHERE target_key = ? AND ref = ?"),
		targetKey, ref,
	).Scan(&held)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check failed deploy hold: %w", err)
	}
	return true, nil
}

// ListFailedDeploys returns all held refs for targetKey ordered by recorded_at
// ascending, then ref ascending.
func (s *Store) ListFailedDeploys(ctx context.Context, targetKey string) (out []FailedDeploy, err error) {
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind("SELECT target_key, ref, reason, request_id, recorded_at FROM failed_deploys WHERE target_key = ? ORDER BY recorded_at ASC, ref ASC"),
		targetKey,
	)
	if err != nil {
		return nil, fmt.Errorf("list failed deploys: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close failed deploy rows: %w", closeErr))
		}
	}()

	out = make([]FailedDeploy, 0)
	for rows.Next() {
		var fd FailedDeploy
		var recordedAt string
		if scanErr := rows.Scan(&fd.TargetKey, &fd.Ref, &fd.Reason, &fd.RequestID, &recordedAt); scanErr != nil {
			return nil, fmt.Errorf("scan failed deploy: %w", scanErr)
		}
		parsed, parseErr := time.Parse(time.RFC3339Nano, recordedAt)
		if parseErr != nil {
			return nil, fmt.Errorf("parse failed deploy recorded_at: %w", parseErr)
		}
		fd.RecordedAt = parsed.UTC()
		out = append(out, fd)
	}
	if iterErr := rows.Err(); iterErr != nil {
		return nil, fmt.Errorf("iterate failed deploy rows: %w", iterErr)
	}
	return out, nil
}

// ClearFailedDeploy removes the hold for (targetKey, ref) and reports whether a
// row was deleted. A WAL is required so EventClearHold is persisted before
// deleting the DB row; nil-WAL stores fail closed with ErrWALRequired.
func (s *Store) ClearFailedDeploy(ctx context.Context, targetKey, ref string) (bool, error) {
	if s.wal == nil {
		return false, ErrWALRequired
	}
	if err := requireNonEmptyTrimmed("target_key", targetKey); err != nil {
		return false, err
	}
	if err := validateOptionalText("target_key", targetKey); err != nil {
		return false, err
	}
	if err := requireNonEmptyTrimmed("ref", ref); err != nil {
		return false, err
	}
	if err := validateOptionalText("ref", ref); err != nil {
		return false, err
	}
	var cleared bool
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		cur, exists, err := s.getHoldTx(ctx, tx, targetKey, ref)
		if err != nil {
			return err
		}
		if err := checkHoldMatchesWAL(s.wal.Events(), targetKey, ref, cur, exists); err != nil {
			return err
		}
		if !exists {
			return nil
		}
		if _, err := s.wal.Append(ctx, wal.Event{
			Time:      time.Now().UTC(),
			Kind:      wal.EventClearHold,
			TargetKey: targetKey,
			DeployRef: ref,
		}); err != nil {
			return err
		}
		res, err := tx.ExecContext(
			ctx,
			s.rebind("DELETE FROM failed_deploys WHERE target_key = ? AND ref = ?"),
			targetKey, ref,
		)
		if err != nil {
			return fmt.Errorf("clear failed deploy: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("clear failed deploy rows affected: %w", err)
		}
		cleared = n > 0
		return nil
	})
	if err != nil {
		return false, err
	}
	return cleared, nil
}

func (s *Store) getHoldTx(ctx context.Context, tx *sql.Tx, targetKey, ref string) (wal.DBHold, bool, error) {
	var (
		h          wal.DBHold
		recordedAt string
	)
	err := tx.QueryRowContext(
		ctx,
		s.rebind("SELECT target_key, ref, reason, request_id, recorded_at FROM failed_deploys WHERE target_key = ? AND ref = ?"),
		targetKey, ref,
	).Scan(&h.TargetKey, &h.Ref, &h.Reason, &h.RequestID, &recordedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return wal.DBHold{}, false, nil
	}
	if err != nil {
		return wal.DBHold{}, false, fmt.Errorf("check failed deploy hold: %w", err)
	}
	parsed, err := time.Parse(time.RFC3339Nano, recordedAt)
	if err != nil {
		return wal.DBHold{}, false, fmt.Errorf("parse failed deploy recorded_at: %w", err)
	}
	h.RecordedAt = parsed.UTC()
	return h, true, nil
}

func checkHoldMatchesWAL(events []wal.Event, targetKey, ref string, cur wal.DBHold, exists bool) error {
	want, seen := wal.FoldHoldState(events, targetKey, ref)
	return checkHoldMatchesWALState(targetKey, ref, want, seen, cur, exists)
}

func checkHoldMatchesWALState(targetKey, ref string, want wal.HoldState, seen bool, cur wal.DBHold, exists bool) error {
	if !seen {
		return nil
	}
	if want.Held != exists {
		return recErr("wal hold state ahead for (%s, %s)", targetKey, ref)
	}
	if want.Held && (cur.Reason != want.Reason || cur.RequestID != want.RequestID || !cur.RecordedAt.UTC().Equal(want.RecordedAt.UTC())) {
		return recErr("wal hold metadata ahead for (%s, %s)", targetKey, ref)
	}
	return nil
}

func (s *Store) getRequestTx(ctx context.Context, tx *sql.Tx, requestID string) (Request, error) {
	row := tx.QueryRowContext(ctx, s.rebind("SELECT "+requestColumns+" FROM requests WHERE id = ?"), requestID)
	req, err := scanRequest(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return Request{}, fmt.Errorf("%w: request %s", ErrNotFound, requestID)
	}
	if err != nil {
		return Request{}, fmt.Errorf("get request %s: %w", requestID, err)
	}
	return req, nil
}

func (s *Store) insertCallerTx(ctx context.Context, tx *sql.Tx, requestID, callerID, idempotencyKey, createdAt string) error {
	_, err := tx.ExecContext(
		ctx,
		s.rebind("INSERT INTO request_callers (request_id, caller_id, idempotency_key, canceled, created_at) VALUES (?, ?, ?, 0, ?)"),
		requestID, callerID, idempotencyKey, createdAt,
	)
	if err != nil {
		return fmt.Errorf("insert request caller: %w", err)
	}
	return nil
}

func scanRequest(scan func(...any) error) (Request, error) {
	var (
		req                 Request
		createdSeq          int64
		classStr            string
		stateStr            string
		outcomeStr          string
		resourcesJSON       string
		unresolvedPlansJSON string
		notBeforeStr        string
		createdAtStr        string
		updatedAtStr        string
	)
	err := scan(
		&req.ID,
		&createdSeq,
		&req.CallerID,
		&req.IdempotencyKey,
		&classStr,
		&req.Priority,
		&req.Operation,
		&req.TargetKey,
		&req.JoinKey,
		&req.CallerDeployRef,
		&req.DeployRef,
		&resourcesJSON,
		&stateStr,
		&outcomeStr,
		&notBeforeStr,
		&req.Reason,
		&req.SupersededBy,
		&unresolvedPlansJSON,
		&createdAtStr,
		&updatedAtStr,
	)
	if err != nil {
		return Request{}, err
	}
	if createdSeq < 0 {
		return Request{}, fmt.Errorf("negative created_seq %d for request %s", createdSeq, req.ID)
	}
	req.CreatedSeq = uint64(createdSeq)
	req.Class = contract.RequestClass(classStr)
	req.State = contract.RequestState(stateStr)
	req.Outcome = contract.Outcome(outcomeStr)

	resources, err := decodeStringSlice(resourcesJSON)
	if err != nil {
		return Request{}, fmt.Errorf("decode resources_json: %w", err)
	}
	req.Resources = resources

	unresolvedPlans, err := decodeStringSlice(unresolvedPlansJSON)
	if err != nil {
		return Request{}, fmt.Errorf("decode unresolved_plans_json: %w", err)
	}
	req.UnresolvedPlans = unresolvedPlans

	if notBeforeStr != "" {
		parsed, err := time.Parse(time.RFC3339Nano, notBeforeStr)
		if err != nil {
			return Request{}, fmt.Errorf("parse not_before: %w", err)
		}
		req.NotBefore = parsed.UTC()
	}
	createdAt, err := time.Parse(time.RFC3339Nano, createdAtStr)
	if err != nil {
		return Request{}, fmt.Errorf("parse created_at: %w", err)
	}
	req.CreatedAt = createdAt.UTC()
	updatedAt, err := time.Parse(time.RFC3339Nano, updatedAtStr)
	if err != nil {
		return Request{}, fmt.Errorf("parse updated_at: %w", err)
	}
	req.UpdatedAt = updatedAt.UTC()
	return req, nil
}

func decodeStringSlice(raw string) ([]string, error) {
	out := make([]string, 0)
	if err := jsonv2.Unmarshal([]byte(raw), &out, jsonv2.RejectUnknownMembers(true)); err != nil {
		return nil, err
	}
	if out == nil {
		return []string{}, nil
	}
	return out, nil
}

func newRequestID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate request id: %w", err)
	}
	return "req-" + hex.EncodeToString(b[:]), nil
}

func requireNonEmptyTrimmed(name, val string) error {
	if val == "" || strings.TrimSpace(val) != val {
		return fmt.Errorf("%w: %s must be non-empty without surrounding whitespace", ErrInvalidRequest, name)
	}
	return nil
}

func validateOptionalText(name, val string) error {
	if val == "" {
		return nil
	}
	if len(val) > maxMetaTextBytes || strings.TrimSpace(val) != val || strings.ContainsFunc(val, unicode.IsControl) {
		return fmt.Errorf("%w: %s must be trimmed, <= %d bytes, without control characters", ErrInvalidRequest, name, maxMetaTextBytes)
	}
	return nil
}

func normalizeNow(t time.Time) time.Time {
	if t.IsZero() {
		return time.Now().UTC()
	}
	return t.UTC()
}

func normalizeOptionalTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC()
}

func formatOptionalTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(fixedTimeLayout)
}
