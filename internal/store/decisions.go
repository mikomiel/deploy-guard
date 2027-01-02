package store

import (
	"context"
	"database/sql"
	jsonv2 "encoding/json/v2"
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
// beyond maxRetainedDecisions.
func (s *Store) RecordDecision(ctx context.Context, rec DecisionRecord) error {
	if s.wal == nil {
		return ErrWALRequired
	}
	if err := validateDecisionRecord(rec); err != nil {
		return err
	}
	return s.withWriteTx(ctx, func(tx *sql.Tx) error {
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
	pinsJSON, err := jsonv2.Marshal(pins, jsonv2.Deterministic(true))
	if err != nil {
		return fmt.Errorf("marshal decision pins: %w", err)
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
	} else {
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) + 1 FROM decision_records").Scan(&seq); err != nil {
			return fmt.Errorf("next decision seq: %w", err)
		}
	}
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
	if cutoff := seq - maxRetainedDecisions; cutoff > 0 {
		if err := s.execTx(ctx, tx, "DELETE FROM decision_records WHERE seq <= ?", cutoff); err != nil {
			return fmt.Errorf("prune decision records: %w", err)
		}
	}
	return nil
}

func (s *Store) reconcileDecisionsTx(ctx context.Context, tx *sql.Tx, events []wal.Event) error {
	for _, ev := range events {
		if ev.Kind != wal.EventRecordDecision {
			continue
		}
		var payload walDecisionPayload
		if err := jsonv2.Unmarshal([]byte(ev.PlanJSON), &payload, jsonv2.RejectUnknownMembers(true)); err != nil {
			return fmt.Errorf("decode wal decision seq=%d: %w", ev.Seq, err)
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
		if err := s.upsertDecisionTx(ctx, tx, int64(ev.Seq), ts, ev.TargetKey, payload.Mode, ev.DeployRef, string(pinsJSON), payload.Decision, payload.Reason); err != nil {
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
