package store

import (
	"context"
	"database/sql"
	jsonv2 "encoding/json/v2"
	"fmt"
	"maps"
	"time"
)

const (
	defaultDecisionLimit = 100
	maxDecisionLimit     = 500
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

// RecordDecision appends one readable decision record to decision_records.
func (s *Store) RecordDecision(ctx context.Context, rec DecisionRecord) error {
	if err := requireNonEmptyTrimmed("target_key", rec.Target); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("mode", rec.Mode); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("decision", rec.Decision); err != nil {
		return err
	}
	pins := maps.Clone(rec.Pins)
	if pins == nil {
		pins = map[string]string{}
	}
	pinsJSON, err := jsonv2.Marshal(pins, jsonv2.Deterministic(true))
	if err != nil {
		return fmt.Errorf("marshal decision pins: %w", err)
	}
	ts := normalizeNow(rec.Time).Format(fixedTimeLayout)
	return s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var nextSeq int64
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) + 1 FROM decision_records").Scan(&nextSeq); err != nil {
			return fmt.Errorf("next decision seq: %w", err)
		}
		return s.execTx(
			ctx, tx,
			`INSERT INTO decision_records (seq, recorded_at, target_key, mode, ref, pins_json, decision, reason)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			nextSeq, ts, rec.Target, rec.Mode, rec.Ref, string(pinsJSON), rec.Decision, rec.Reason,
		)
	})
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
