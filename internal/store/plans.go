package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

const maxPlanWALBytes = 512 << 10

// SavedPlan persists the canonical plan evaluated for a (target_key, ref) so
// execution reserves and resolves the exact pins, stages, and resources planned.
type SavedPlan struct {
	TargetKey  string
	Ref        string
	Pins       map[string]string
	Stages     []driver.StageSpec
	Resources  []string
	RecordedAt time.Time
}

type walPlanPayload struct {
	Pins      map[string]string  `json:"pins"`
	Stages    []driver.StageSpec `json:"stages"`
	Resources []string           `json:"resources"`
}

// CanonicalPlanData holds the single canonical representation shared by
// plan digesting, database comparison, and WAL persistence.
type CanonicalPlanData struct {
	Pins        map[string]string
	Stages      []driver.StageSpec
	Resources   []string
	PinsJSON    string
	StagesJSON  string
	ResJSON     string
	PayloadJSON string
	Digest      string
}

// CanonicalPlan normalizes pins, topologically ordered stages (with sorted
// DependsOn and nil empty slices), and canonical resources, and computes their
// SHA-256 digest over the exact deterministic JSON payload persisted in WAL.
func CanonicalPlan(pins map[string]string, stages []driver.StageSpec, resources []string) (CanonicalPlanData, error) {
	canon, err := contract.CanonicalResources(resources...)
	if err != nil {
		return CanonicalPlanData{}, fmt.Errorf("%w: plan resources: %w", ErrInvalidRequest, err)
	}
	ordered, err := driver.OrderStages(stages)
	if err != nil {
		return CanonicalPlanData{}, fmt.Errorf("%w: plan stages: %w", ErrInvalidRequest, err)
	}
	for i := range ordered {
		if len(ordered[i].DependsOn) == 0 {
			ordered[i].DependsOn = nil
		} else {
			deps := slices.Clone(ordered[i].DependsOn)
			slices.Sort(deps)
			ordered[i].DependsOn = deps
		}
		if len(ordered[i].Resources) == 0 {
			ordered[i].Resources = nil
		}
	}
	normPins := maps.Clone(pins)
	if normPins == nil {
		normPins = map[string]string{}
	}
	pinsJSON, err := jsonv2.Marshal(normPins, jsonv2.Deterministic(true))
	if err != nil {
		return CanonicalPlanData{}, fmt.Errorf("marshal plan pins: %w", err)
	}
	stagesJSON, err := jsonv2.Marshal(ordered, jsonv2.Deterministic(true))
	if err != nil {
		return CanonicalPlanData{}, fmt.Errorf("marshal plan stages: %w", err)
	}
	resJSON, err := marshalStringSlice(canon)
	if err != nil {
		return CanonicalPlanData{}, fmt.Errorf("marshal plan resources: %w", err)
	}
	payload, err := jsonv2.Marshal(walPlanPayload{
		Pins:      normPins,
		Stages:    ordered,
		Resources: canon,
	}, jsonv2.Deterministic(true))
	if err != nil {
		return CanonicalPlanData{}, fmt.Errorf("marshal wal plan payload: %w", err)
	}
	sum := sha256.Sum256(payload)
	return CanonicalPlanData{
		Pins:        normPins,
		Stages:      ordered,
		Resources:   canon,
		PinsJSON:    string(pinsJSON),
		StagesJSON:  string(stagesJSON),
		ResJSON:     resJSON,
		PayloadJSON: string(payload),
		Digest:      hex.EncodeToString(sum[:]),
	}, nil
}

// SavePlan persists the canonical plan to the WAL before upserting saved_plans
// so failover onto an empty or lagging standby recovers the exact plan.
func (s *Store) SavePlan(ctx context.Context, p SavedPlan) error {
	if s.wal == nil {
		return ErrWALRequired
	}
	if err := requireNonEmptyTrimmed("target_key", p.TargetKey); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("ref", p.Ref); err != nil {
		return err
	}
	cp, err := CanonicalPlan(p.Pins, p.Stages, p.Resources)
	if err != nil {
		return err
	}
	if len(cp.PayloadJSON) > maxPlanWALBytes {
		return fmt.Errorf("%w: plan exceeds %d bytes", ErrInvalidRequest, maxPlanWALBytes)
	}
	now := normalizeNow(p.RecordedAt)
	ts := now.Format(fixedTimeLayout)
	return s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var curPins, curStages, curRes string
		qErr := tx.QueryRowContext(
			ctx,
			s.rebind("SELECT pins_json, stages_json, resources_json FROM saved_plans WHERE target_key = ? AND ref = ?"),
			p.TargetKey, p.Ref,
		).Scan(&curPins, &curStages, &curRes)
		if qErr == nil && curPins == cp.PinsJSON && curStages == cp.StagesJSON && curRes == cp.ResJSON {
			return nil
		}
		if qErr == nil {
			var activeID string
			aErr := tx.QueryRowContext(
				ctx,
				s.rebind("SELECT id FROM requests WHERE target_key = ? AND deploy_ref = ? AND state IN ('queued','waiting_approval','running','uncertain') LIMIT 1"),
				p.TargetKey, p.Ref,
			).Scan(&activeID)
			if aErr == nil {
				return fmt.Errorf("%w: plan (%s, %s) is bound to active request %s", ErrIdempotencyConflict, p.TargetKey, p.Ref, activeID)
			}
			if !errors.Is(aErr, sql.ErrNoRows) {
				return fmt.Errorf("check active requests for plan (%s, %s): %w", p.TargetKey, p.Ref, aErr)
			}
		}
		if qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
			return fmt.Errorf("check existing plan (%s, %s): %w", p.TargetKey, p.Ref, qErr)
		}
		if _, err := s.wal.Append(ctx, wal.Event{
			Time:      now,
			Kind:      wal.EventSavePlan,
			TargetKey: p.TargetKey,
			DeployRef: p.Ref,
			PlanJSON:  cp.PayloadJSON,
		}); err != nil {
			return err
		}
		return s.upsertPlanTx(ctx, tx, p.TargetKey, p.Ref, cp.PinsJSON, cp.StagesJSON, cp.ResJSON, ts)
	})
}

func (s *Store) upsertPlanTx(ctx context.Context, tx *sql.Tx, targetKey, ref, pinsJSON, stagesJSON, resJSON, ts string) error {
	return s.execTx(
		ctx, tx,
		`INSERT INTO saved_plans (target_key, ref, pins_json, stages_json, resources_json, recorded_at)
		 VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT (target_key, ref) DO UPDATE SET
			pins_json = excluded.pins_json,
			stages_json = excluded.stages_json,
			resources_json = excluded.resources_json,
			recorded_at = excluded.recorded_at`,
		targetKey, ref, pinsJSON, stagesJSON, resJSON, ts,
	)
}

func (s *Store) reconcilePlansTx(ctx context.Context, tx *sql.Tx, events []wal.Event) error {
	type planKey struct{ target, ref string }
	latest := make(map[planKey]wal.Event)
	for _, ev := range events {
		if ev.Kind != wal.EventSavePlan {
			continue
		}
		latest[planKey{target: ev.TargetKey, ref: ev.DeployRef}] = ev
	}
	for k, ev := range latest {
		var payload walPlanPayload
		if err := jsonv2.Unmarshal([]byte(ev.PlanJSON), &payload, jsonv2.RejectUnknownMembers(true)); err != nil {
			return fmt.Errorf("decode wal plan (%s, %s): %w", k.target, k.ref, err)
		}
		cp, err := CanonicalPlan(payload.Pins, payload.Stages, payload.Resources)
		if err != nil {
			return fmt.Errorf("validate wal plan (%s, %s): %w", k.target, k.ref, err)
		}
		ts := normalizeNow(ev.Time).Format(fixedTimeLayout)
		if err := s.upsertPlanTx(ctx, tx, k.target, k.ref, cp.PinsJSON, cp.StagesJSON, cp.ResJSON, ts); err != nil {
			return fmt.Errorf("reconcile saved plan (%s, %s): %w", k.target, k.ref, err)
		}
	}
	if err := s.reconcileLastSucceededTx(ctx, tx, events); err != nil {
		return err
	}
	if err := s.reconcileSettleOriginsTx(ctx, tx, events); err != nil {
		return err
	}
	return s.reconcileDecisionsTx(ctx, tx, events)
}

// SettleOrigin durably tracks trusted daemon-observed timestamps for an
// undeployed forge ref span across restarts, page slides, and force-pushes.
// OriginAt is when the undeployed span was first observed; HeadSeenAt is when
// the current HeadSHA was first observed (neither trusts Git committer.date).
type SettleOrigin struct {
	TargetKey  string
	Repo       string
	HeadSHA    string
	OriginAt   time.Time
	HeadSeenAt time.Time
}

// GetSettleOrigin returns the persisted settle origin for targetKey, if any.
func (s *Store) GetSettleOrigin(ctx context.Context, targetKey string) (SettleOrigin, bool, error) {
	if err := requireNonEmptyTrimmed("target_key", targetKey); err != nil {
		return SettleOrigin{}, false, err
	}
	var repo, head, ts, seenTS string
	err := s.db.QueryRowContext(
		ctx,
		s.rebind("SELECT repo, head_sha, origin_at, head_seen_at FROM settle_origins WHERE target_key = ?"),
		targetKey,
	).Scan(&repo, &head, &ts, &seenTS)
	if errors.Is(err, sql.ErrNoRows) {
		return SettleOrigin{}, false, nil
	}
	if err != nil {
		return SettleOrigin{}, false, fmt.Errorf("read settle origin %s: %w", targetKey, err)
	}
	at, err := time.Parse(fixedTimeLayout, ts)
	if err != nil {
		return SettleOrigin{}, false, fmt.Errorf("parse settle origin %s timestamp: %w", targetKey, err)
	}
	seenAt, err := time.Parse(fixedTimeLayout, seenTS)
	if err != nil {
		return SettleOrigin{}, false, fmt.Errorf("parse settle origin %s head_seen_at: %w", targetKey, err)
	}
	return SettleOrigin{TargetKey: targetKey, Repo: repo, HeadSHA: head, OriginAt: at.UTC(), HeadSeenAt: seenAt.UTC()}, true, nil
}

// SaveSettleOrigin appends EventSettleOrigin to the WAL and upserts settle_origins
// if the stored row differs from o.
func (s *Store) SaveSettleOrigin(ctx context.Context, o SettleOrigin) error {
	if s.wal == nil {
		return ErrWALRequired
	}
	if err := requireNonEmptyTrimmed("target_key", o.TargetKey); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("repo", o.Repo); err != nil {
		return err
	}
	if strings.Contains(o.Repo, "|") {
		return fmt.Errorf("%w: settle origin repo must not contain '|'", ErrInvalidRequest)
	}
	if err := requireNonEmptyTrimmed("head_sha", o.HeadSHA); err != nil {
		return err
	}
	if o.OriginAt.IsZero() {
		return fmt.Errorf("%w: settle origin timestamp required", ErrInvalidRequest)
	}
	at := o.OriginAt.UTC()
	seenAt := o.HeadSeenAt.UTC()
	if seenAt.IsZero() {
		seenAt = at
	}
	ts := at.Format(fixedTimeLayout)
	seenTS := seenAt.Format(fixedTimeLayout)
	return s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var curRepo, curHead, curTS, curSeenTS string
		qErr := tx.QueryRowContext(
			ctx,
			s.rebind("SELECT repo, head_sha, origin_at, head_seen_at FROM settle_origins WHERE target_key = ?"),
			o.TargetKey,
		).Scan(&curRepo, &curHead, &curTS, &curSeenTS)
		if qErr == nil && curRepo == o.Repo && curHead == o.HeadSHA && curTS == ts && curSeenTS == seenTS {
			return nil
		}
		if qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
			return fmt.Errorf("check settle origin %s: %w", o.TargetKey, qErr)
		}
		if _, err := s.wal.Append(ctx, wal.Event{
			Time:      at,
			Kind:      wal.EventSettleOrigin,
			TargetKey: o.TargetKey,
			DeployRef: o.HeadSHA,
			Reason:    o.Repo + "|" + seenTS,
		}); err != nil {
			return err
		}
		return s.upsertSettleOriginTx(ctx, tx, o.TargetKey, o.Repo, o.HeadSHA, ts, seenTS)
	})
}

// ClearSettleOrigin removes any persisted settle origin for targetKey after
// appending EventClearSettleOrigin to the WAL.
func (s *Store) ClearSettleOrigin(ctx context.Context, targetKey string) error {
	if s.wal == nil {
		return ErrWALRequired
	}
	if err := requireNonEmptyTrimmed("target_key", targetKey); err != nil {
		return err
	}
	return s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var existing string
		qErr := tx.QueryRowContext(
			ctx,
			s.rebind("SELECT target_key FROM settle_origins WHERE target_key = ?"),
			targetKey,
		).Scan(&existing)
		if errors.Is(qErr, sql.ErrNoRows) {
			return nil
		}
		if qErr != nil {
			return fmt.Errorf("check settle origin %s: %w", targetKey, qErr)
		}
		if _, err := s.wal.Append(ctx, wal.Event{
			Time:      time.Now().UTC(),
			Kind:      wal.EventClearSettleOrigin,
			TargetKey: targetKey,
		}); err != nil {
			return err
		}
		return s.execTx(ctx, tx, "DELETE FROM settle_origins WHERE target_key = ?", targetKey)
	})
}

func (s *Store) upsertSettleOriginTx(ctx context.Context, tx *sql.Tx, targetKey, repo, headSHA, ts, seenTS string) error {
	return s.execTx(
		ctx, tx,
		`INSERT INTO settle_origins (target_key, repo, head_sha, origin_at, head_seen_at)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT (target_key) DO UPDATE SET
			repo = excluded.repo,
			head_sha = excluded.head_sha,
			origin_at = excluded.origin_at,
			head_seen_at = excluded.head_seen_at`,
		targetKey, repo, headSHA, ts, seenTS,
	)
}

func (s *Store) reconcileSettleOriginsTx(ctx context.Context, tx *sql.Tx, events []wal.Event) error {
	for _, ev := range events {
		switch ev.Kind {
		case wal.EventSettleOrigin:
			ts := normalizeNow(ev.Time).Format(fixedTimeLayout)
			repo, seenTS, ok := strings.Cut(ev.Reason, "|")
			if !ok {
				repo = ev.Reason
				seenTS = ts
			} else if _, pErr := time.Parse(fixedTimeLayout, seenTS); pErr != nil {
				return fmt.Errorf("reconcile settle origin (%s): invalid head_seen_at %q: %w", ev.TargetKey, seenTS, pErr)
			}
			if err := s.upsertSettleOriginTx(ctx, tx, ev.TargetKey, repo, ev.DeployRef, ts, seenTS); err != nil {
				return fmt.Errorf("reconcile settle origin (%s): %w", ev.TargetKey, err)
			}
		case wal.EventClearSettleOrigin:
			if err := s.execTx(ctx, tx, "DELETE FROM settle_origins WHERE target_key = ?", ev.TargetKey); err != nil {
				return fmt.Errorf("clear settle origin (%s): %w", ev.TargetKey, err)
			}
		}
	}
	return nil
}

func (s *Store) recordLastSucceededTx(ctx context.Context, tx *sql.Tx, targetKey, deployRef string, termSeq uint64) error {
	return s.execTx(
		ctx, tx,
		`INSERT INTO last_succeeded_deploys (target_key, deploy_ref, terminal_seq)
		 VALUES (?, ?, ?)
		 ON CONFLICT (target_key) DO UPDATE SET
			deploy_ref = excluded.deploy_ref,
			terminal_seq = excluded.terminal_seq
		 WHERE excluded.terminal_seq > last_succeeded_deploys.terminal_seq`,
		targetKey, deployRef, int64(termSeq),
	)
}

func (s *Store) reconcileLastSucceededTx(ctx context.Context, tx *sql.Tx, events []wal.Event) error {
	classByID := make(map[string]contract.RequestClass)
	for _, ev := range events {
		if ev.RequestMeta != nil && ev.RequestID != "" {
			classByID[ev.RequestID] = ev.RequestMeta.Class
		}
	}
	for _, ev := range events {
		if ev.Kind != wal.EventTerminal || ev.TargetKey == "" || ev.State != contract.StateSucceeded || ev.DeployRef == "" {
			continue
		}
		cls, ok := classByID[ev.RequestID]
		if !ok {
			var dbClass string
			qErr := tx.QueryRowContext(ctx, s.rebind("SELECT class FROM requests WHERE id = ?"), ev.RequestID).Scan(&dbClass)
			if errors.Is(qErr, sql.ErrNoRows) {
				continue
			}
			if qErr != nil {
				return fmt.Errorf("read request class for %s: %w", ev.RequestID, qErr)
			}
			cls = contract.RequestClass(dbClass)
		}
		if cls == contract.ClassDeploy {
			if err := s.recordLastSucceededTx(ctx, tx, ev.TargetKey, ev.DeployRef, ev.Seq); err != nil {
				return fmt.Errorf("reconcile last succeeded (%s): %w", ev.TargetKey, err)
			}
		}
	}
	return nil
}

// GetPlan returns the persisted plan for (targetKey, ref), if any.
func (s *Store) GetPlan(ctx context.Context, targetKey, ref string) (SavedPlan, bool, error) {
	var (
		pinsJSON, stagesJSON, resJSON, recordedAt string
	)
	err := s.db.QueryRowContext(
		ctx,
		s.rebind("SELECT pins_json, stages_json, resources_json, recorded_at FROM saved_plans WHERE target_key = ? AND ref = ?"),
		targetKey, ref,
	).Scan(&pinsJSON, &stagesJSON, &resJSON, &recordedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return SavedPlan{}, false, nil
	}
	if err != nil {
		return SavedPlan{}, false, fmt.Errorf("get saved plan (%s, %s): %w", targetKey, ref, err)
	}
	var pins map[string]string
	if err := jsonv2.Unmarshal([]byte(pinsJSON), &pins); err != nil {
		return SavedPlan{}, false, fmt.Errorf("decode plan pins: %w", err)
	}
	var stages []driver.StageSpec
	if err := jsonv2.Unmarshal([]byte(stagesJSON), &stages); err != nil {
		return SavedPlan{}, false, fmt.Errorf("decode plan stages: %w", err)
	}
	var res []string
	if err := jsonv2.Unmarshal([]byte(resJSON), &res); err != nil {
		return SavedPlan{}, false, fmt.Errorf("decode plan resources: %w", err)
	}
	ts, err := time.Parse(time.RFC3339Nano, recordedAt)
	if err != nil {
		return SavedPlan{}, false, fmt.Errorf("parse plan recorded_at: %w", err)
	}
	return SavedPlan{
		TargetKey:  targetKey,
		Ref:        ref,
		Pins:       maps.Clone(pins),
		Stages:     slices.Clone(stages),
		Resources:  res,
		RecordedAt: ts.UTC(),
	}, true, nil
}

// LastSucceededRef returns the most recently completed succeeded deploy_ref
// for targetKey (class=deploy only) via the indexed last_succeeded_deploys
// table ordered by immutable WAL terminal sequence.
func (s *Store) LastSucceededRef(ctx context.Context, targetKey string) (string, error) {
	var ref string
	err := s.db.QueryRowContext(
		ctx,
		s.rebind("SELECT deploy_ref FROM last_succeeded_deploys WHERE target_key = ?"),
		targetKey,
	).Scan(&ref)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read last succeeded ref for %s: %w", targetKey, err)
	}
	return ref, nil
}

// GetByCallerKey looks up the request associated with (callerID, idempotencyKey).
func (s *Store) GetByCallerKey(ctx context.Context, callerID, idempotencyKey string) (Request, bool, error) {
	var reqID string
	err := s.db.QueryRowContext(
		ctx,
		s.rebind("SELECT request_id FROM request_callers WHERE caller_id = ? AND idempotency_key = ?"),
		callerID, idempotencyKey,
	).Scan(&reqID)
	if errors.Is(err, sql.ErrNoRows) {
		return Request{}, false, nil
	}
	if err != nil {
		return Request{}, false, fmt.Errorf("lookup caller key: %w", err)
	}
	req, err := s.Get(ctx, reqID)
	if err != nil {
		return Request{}, false, err
	}
	return req, true, nil
}
