package store

import (
	"context"
	"database/sql"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/mikomiel/deploy-guard/internal/wal"
)

const (
	defaultDecisionLimit = 100
	maxDecisionLimit     = 500
	maxRetainedDecisions = 1000
)

// DecisionRecord is one persisted trigger or shadow admission decision.
type DecisionRecord struct {
	Seq      int64             `json:"seq"`
	Time     time.Time         `json:"time"`
	Target   string            `json:"target"`
	Mode     string            `json:"mode"`
	Ref      string            `json:"ref,omitzero"`
	Pins     map[string]string `json:"pins,omitzero"`
	Decision string            `json:"decision"`
	Reason   string            `json:"reason"`
}

type walDecisionPayload struct {
	Mode     string            `json:"mode"`
	Pins     map[string]string `json:"pins,omitzero"`
	Decision string            `json:"decision"`
	Reason   string            `json:"reason"`
}

// RecordDecision appends EventRecordDecision to the WAL before inserting into
// decision_records (keyed by WAL seq for idempotent replay) and prunes rows
// beyond maxRetainedDecisions. Consecutive identical decisions for the same
// target (same mode, ref, pins, decision, and reason) are suppressed so idle
// polling cannot grow the WAL unboundedly.
func (s *Store) RecordDecision(ctx context.Context, rec DecisionRecord) error {
	if s.wal == nil {
		return ErrWALRequired
	}
	if err := validateDecisionRecord(rec); err != nil {
		return err
	}
	return s.withWriteTx(ctx, func(tx *sql.Tx) error {
		pins := maps.Clone(rec.Pins)
		if pins == nil {
			pins = map[string]string{}
		}
		pinsJSON, err := jsonv2.Marshal(pins, jsonv2.Deterministic(true))
		if err != nil {
			return fmt.Errorf("marshal decision pins: %w", err)
		}
		var curMode, curRef, curPins, curDec, curReason string
		qErr := tx.QueryRowContext(
			ctx,
			s.rebind("SELECT mode, ref, pins_json, decision, reason FROM decision_records WHERE target_key = ? ORDER BY seq DESC LIMIT 1"),
			rec.Target,
		).Scan(&curMode, &curRef, &curPins, &curDec, &curReason)
		if qErr == nil && curMode == rec.Mode && curRef == rec.Ref && curPins == string(pinsJSON) && curDec == rec.Decision && curReason == rec.Reason {
			return nil
		}
		if qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
			return fmt.Errorf("check latest decision for %s: %w", rec.Target, qErr)
		}
		return s.insertDecisionTx(ctx, tx, rec)
	})
}

func validateDecisionRecord(rec DecisionRecord) error {
	if err := requireNonEmptyTrimmed("target_key", rec.Target); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("mode", rec.Mode); err != nil {
		return err
	}
	return requireNonEmptyTrimmed("decision", rec.Decision)
}

func (s *Store) insertDecisionTx(ctx context.Context, tx *sql.Tx, rec DecisionRecord) error {
	pins := maps.Clone(rec.Pins)
	if pins == nil {
		pins = map[string]string{}
	}
	at := normalizeNow(rec.Time)
	var seq int64
	if s.wal != nil {
		payloadJSON, err := jsonv2.Marshal(walDecisionPayload{
			Mode:     rec.Mode,
			Pins:     pins,
			Decision: rec.Decision,
			Reason:   rec.Reason,
		}, jsonv2.Deterministic(true))
		if err != nil {
			return fmt.Errorf("marshal wal decision: %w", err)
		}
		if len(payloadJSON) > maxPlanWALBytes {
			return fmt.Errorf("%w: decision exceeds %d bytes", ErrInvalidRequest, maxPlanWALBytes)
		}
		ev, err := s.wal.Append(ctx, wal.Event{
			Time:      at,
			Kind:      wal.EventRecordDecision,
			TargetKey: rec.Target,
			DeployRef: rec.Ref,
			PlanJSON:  string(payloadJSON),
		})
		if err != nil {
			return err
		}
		seq = int64(ev.Seq)
	}
	return s.insertDecisionWithSeqTx(ctx, tx, seq, rec)
}

func (s *Store) insertDecisionWithSeqTx(ctx context.Context, tx *sql.Tx, seq int64, rec DecisionRecord) error {
	pins := maps.Clone(rec.Pins)
	if pins == nil {
		pins = map[string]string{}
	}
	pinsJSON, err := jsonv2.Marshal(pins, jsonv2.Deterministic(true))
	if err != nil {
		return fmt.Errorf("marshal decision pins: %w", err)
	}
	if seq == 0 {
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) + 1 FROM decision_records").Scan(&seq); err != nil {
			return fmt.Errorf("next decision seq: %w", err)
		}
	}
	at := normalizeNow(rec.Time)
	return s.upsertDecisionTx(ctx, tx, seq, at.Format(fixedTimeLayout), rec.Target, rec.Mode, rec.Ref, string(pinsJSON), rec.Decision, rec.Reason)
}

func (s *Store) upsertDecisionTx(ctx context.Context, tx *sql.Tx, seq int64, ts, target, mode, ref, pinsJSON, decision, reason string) error {
	if err := s.execTx(
		ctx, tx,
		`INSERT INTO decision_records (seq, recorded_at, target_key, mode, ref, pins_json, decision, reason)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (seq) DO NOTHING`,
		seq, ts, target, mode, ref, pinsJSON, decision, reason,
	); err != nil {
		return err
	}
	// Prune strictly by decision row count (not global WAL seq) so unrelated
	// queue/lifecycle events never shorten decision retention.
	if err := s.execTx(
		ctx, tx,
		s.rebind(`DELETE FROM decision_records WHERE seq NOT IN (
			SELECT seq FROM decision_records ORDER BY seq DESC LIMIT ?
		)`),
		maxRetainedDecisions,
	); err != nil {
		return fmt.Errorf("prune decision records: %w", err)
	}
	return nil
}

func (s *Store) reconcileDecisionsTx(ctx context.Context, tx *sql.Tx, events []wal.Event) error {
	for _, ev := range events {
		var (
			target  string
			ref     string
			payload walDecisionPayload
		)
		switch ev.Kind {
		case wal.EventRecordDecision:
			if err := jsonv2.Unmarshal([]byte(ev.PlanJSON), &payload, jsonv2.RejectUnknownMembers(true)); err != nil {
				return fmt.Errorf("decode wal decision seq=%d: %w", ev.Seq, err)
			}
			target = ev.TargetKey
			ref = ev.DeployRef
		case wal.EventEnqueue:
			if ev.RequestMeta == nil || ev.RequestMeta.Decision == nil {
				continue
			}
			d := ev.RequestMeta.Decision
			payload = walDecisionPayload{Mode: d.Mode, Pins: d.Pins, Decision: d.Decision, Reason: d.Reason}
			target = ev.RequestMeta.TargetKey
			ref = ev.RequestMeta.CallerDeployRef
		default:
			continue
		}
		pins := maps.Clone(payload.Pins)
		if pins == nil {
			pins = map[string]string{}
		}
		pinsJSON, err := jsonv2.Marshal(pins, jsonv2.Deterministic(true))
		if err != nil {
			return fmt.Errorf("marshal reconciled decision pins seq=%d: %w", ev.Seq, err)
		}
		ts := normalizeNow(ev.Time).Format(fixedTimeLayout)
		if err := s.upsertDecisionTx(ctx, tx, int64(ev.Seq), ts, target, payload.Mode, ref, string(pinsJSON), payload.Decision, payload.Reason); err != nil {
			return fmt.Errorf("reconcile decision seq=%d: %w", ev.Seq, err)
		}
	}
	return nil
}

// ListDecisions returns the most recent decision records (newest first). When
// targetKey is non-empty, only records for that target are returned.
func (s *Store) ListDecisions(ctx context.Context, targetKey string, limit int) ([]DecisionRecord, error) {
	if limit <= 0 {
		limit = defaultDecisionLimit
	}
	if limit > maxDecisionLimit {
		limit = maxDecisionLimit
	}
	var (
		rows *sql.Rows
		err  error
	)
	if targetKey != "" {
		rows, err = s.db.QueryContext(
			ctx,
			s.rebind(`SELECT seq, recorded_at, target_key, mode, ref, pins_json, decision, reason
				FROM decision_records WHERE target_key = ? ORDER BY seq DESC LIMIT ?`),
			targetKey, limit,
		)
	} else {
		rows, err = s.db.QueryContext(
			ctx,
			s.rebind(`SELECT seq, recorded_at, target_key, mode, ref, pins_json, decision, reason
				FROM decision_records ORDER BY seq DESC LIMIT ?`),
			limit,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("query decision records: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]DecisionRecord, 0)
	for rows.Next() {
		var (
			rec      DecisionRecord
			ts       string
			pinsJSON string
		)
		if err := rows.Scan(&rec.Seq, &ts, &rec.Target, &rec.Mode, &rec.Ref, &pinsJSON, &rec.Decision, &rec.Reason); err != nil {
			return nil, fmt.Errorf("scan decision record: %w", err)
		}
		parsed, err := time.Parse(fixedTimeLayout, ts)
		if err != nil {
			return nil, fmt.Errorf("parse decision record %d timestamp: %w", rec.Seq, err)
		}
		rec.Time = parsed.UTC()
		if pinsJSON != "" && pinsJSON != "{}" {
			if err := jsonv2.Unmarshal([]byte(pinsJSON), &rec.Pins); err != nil {
				return nil, fmt.Errorf("decode decision record %d pins: %w", rec.Seq, err)
			}
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate decision records: %w", err)
	}
	return out, nil
}
