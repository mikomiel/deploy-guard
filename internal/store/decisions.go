package store

import (
	"context"
	"database/sql"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"time"

	"github.com/mikomiel/deploy-guard/internal/wal"
)

const (
	defaultDecisionLimit = 100
	maxDecisionLimit     = 500
	maxRetainedDecisions = 1000
	decisionJournalName  = "decisions.json"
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

type decisionJournal struct {
	NextSeq int64            `json:"next_seq"`
	Records []DecisionRecord `json:"records"`
}

func (s *Store) decisionJournalPath() string {
	if s.wal == nil || s.wal.Path() == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(s.wal.Path()), decisionJournalName)
}

func readDecisionJournal(path string) (decisionJournal, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return decisionJournal{NextSeq: 1}, nil
	}
	if err != nil {
		return decisionJournal{}, fmt.Errorf("read decision journal %s: %w", path, err)
	}
	var j decisionJournal
	if err := jsonv2.Unmarshal(data, &j, jsonv2.RejectUnknownMembers(true)); err != nil {
		return decisionJournal{}, fmt.Errorf("decode decision journal %s: %w", path, err)
	}
	if j.NextSeq < 1 {
		j.NextSeq = 1
	}
	return j, nil
}

func writeDecisionJournal(path string, j decisionJournal) error {
	if len(j.Records) > maxRetainedDecisions {
		j.Records = j.Records[len(j.Records)-maxRetainedDecisions:]
	}
	data, err := jsonv2.Marshal(j, jsonv2.Deterministic(true))
	if err != nil {
		return fmt.Errorf("encode decision journal: %w", err)
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, decisionJournalName+".tmp.*")
	if err != nil {
		return fmt.Errorf("create decision journal temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return errors.Join(fmt.Errorf("chmod decision journal temp file: %w", err), tmp.Close())
	}
	if _, err := tmp.Write(data); err != nil {
		return errors.Join(fmt.Errorf("write decision journal temp file: %w", err), tmp.Close())
	}
	if err := tmp.Sync(); err != nil {
		return errors.Join(fmt.Errorf("sync decision journal temp file: %w", err), tmp.Close())
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close decision journal temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename decision journal: %w", err)
	}
	cleanup = false
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open decision journal dir: %w", err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	return errors.Join(syncErr, closeErr)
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

// RecordDecision persists a standalone trigger/shadow decision into a bounded
// atomic snapshot file (<wal_dir>/decisions.json, capped at maxRetainedDecisions)
// before upserting into decision_records. Writing outside the append-only WAL
// keeps disk, heap, and startup replay strictly O(maxRetainedDecisions) even
// under alternating poll outcomes forever.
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
		if err := ctx.Err(); err != nil {
			return err
		}
		jpath := s.decisionJournalPath()
		var seq int64
		at := normalizeNow(rec.Time)
		if jpath != "" {
			j, err := readDecisionJournal(jpath)
			if err != nil {
				return err
			}
			var dbMaxSeq int64
			if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) FROM decision_records WHERE entry_id LIKE 'dec-%'").Scan(&dbMaxSeq); err != nil {
				return fmt.Errorf("max decision seq: %w", err)
			}
			seq = max(j.NextSeq, dbMaxSeq+1)
			for _, existing := range j.Records {
				if existing.Seq >= seq {
					seq = existing.Seq + 1
				}
			}
			j.NextSeq = seq + 1
			entry := DecisionRecord{
				Seq:      seq,
				Time:     at,
				Target:   rec.Target,
				Mode:     rec.Mode,
				Ref:      rec.Ref,
				Pins:     pins,
				Decision: rec.Decision,
				Reason:   rec.Reason,
			}
			j.Records = append(j.Records, entry)
			if err := writeDecisionJournal(jpath, j); err != nil {
				return err
			}
		} else {
			if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) FROM decision_records WHERE entry_id LIKE 'dec-%'").Scan(&seq); err != nil {
				return fmt.Errorf("next decision seq: %w", err)
			}
			seq++
		}
		entryID := fmt.Sprintf("dec-%020d", seq)
		if err := s.upsertDecisionTx(ctx, tx, entryID, seq, at.Format(fixedTimeLayout), rec.Target, rec.Mode, rec.Ref, string(pinsJSON), rec.Decision, rec.Reason); err != nil {
			return err
		}
		return s.pruneDecisionsTx(ctx, tx, "dec-%")
	})
}

func (s *Store) insertDecisionWithSeqTx(ctx context.Context, tx *sql.Tx, walSeq int64, rec DecisionRecord) error {
	pins := maps.Clone(rec.Pins)
	if pins == nil {
		pins = map[string]string{}
	}
	pinsJSON, err := jsonv2.Marshal(pins, jsonv2.Deterministic(true))
	if err != nil {
		return fmt.Errorf("marshal decision pins: %w", err)
	}
	if walSeq == 0 {
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) + 1 FROM decision_records").Scan(&walSeq); err != nil {
			return fmt.Errorf("next decision seq: %w", err)
		}
	}
	at := normalizeNow(rec.Time)
	entryID := fmt.Sprintf("wal-%020d", walSeq)
	if err := s.upsertDecisionTx(ctx, tx, entryID, walSeq, at.Format(fixedTimeLayout), rec.Target, rec.Mode, rec.Ref, string(pinsJSON), rec.Decision, rec.Reason); err != nil {
		return err
	}
	return s.pruneDecisionsTx(ctx, tx, "wal-%")
}

func (s *Store) upsertDecisionTx(ctx context.Context, tx *sql.Tx, entryID string, seq int64, ts, target, mode, ref, pinsJSON, decision, reason string) error {
	return s.execTx(
		ctx, tx,
		`INSERT INTO decision_records (entry_id, seq, recorded_at, target_key, mode, ref, pins_json, decision, reason)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (entry_id) DO NOTHING`,
		entryID, seq, ts, target, mode, ref, pinsJSON, decision, reason,
	)
}

func (s *Store) pruneDecisionsTx(ctx context.Context, tx *sql.Tx, prefixes ...string) error {
	// Prune standalone (dec-*) and WAL-embedded (wal-*) decisions strictly by
	// insertion sequence (seq DESC), matching decisions.json and WAL order even
	// when concurrent polls persist out-of-timestamp order.
	for _, prefix := range prefixes {
		if err := s.execTx(
			ctx, tx,
			s.rebind(`DELETE FROM decision_records WHERE entry_id LIKE ? AND entry_id < COALESCE((
				SELECT entry_id FROM decision_records WHERE entry_id LIKE ? ORDER BY entry_id DESC LIMIT 1 OFFSET ?
			), '')`),
			prefix, prefix, maxRetainedDecisions-1,
		); err != nil {
			return fmt.Errorf("prune decision records (%s): %w", prefix, err)
		}
	}
	return nil
}

func (s *Store) reconcileDecisionsTx(ctx context.Context, tx *sql.Tx, events []wal.Event) error {
	// 1. Replay enqueue decisions embedded atomically in EventEnqueue.
	for _, ev := range events {
		if ev.Kind != wal.EventEnqueue || ev.RequestMeta == nil || ev.RequestMeta.Decision == nil {
			continue
		}
		d := ev.RequestMeta.Decision
		pins := maps.Clone(d.Pins)
		if pins == nil {
			pins = map[string]string{}
		}
		pinsJSON, err := jsonv2.Marshal(pins, jsonv2.Deterministic(true))
		if err != nil {
			return fmt.Errorf("marshal reconciled decision pins seq=%d: %w", ev.Seq, err)
		}
		ts := normalizeNow(ev.Time).Format(fixedTimeLayout)
		entryID := fmt.Sprintf("wal-%020d", ev.Seq)
		if err := s.upsertDecisionTx(ctx, tx, entryID, int64(ev.Seq), ts, ev.RequestMeta.TargetKey, d.Mode, ev.RequestMeta.CallerDeployRef, string(pinsJSON), d.Decision, d.Reason); err != nil {
			return fmt.Errorf("reconcile enqueue decision seq=%d: %w", ev.Seq, err)
		}
	}
	// 2. Replay bounded standalone decisions from <wal_dir>/decisions.json.
	jpath := s.decisionJournalPath()
	if jpath != "" {
		j, err := readDecisionJournal(jpath)
		if err != nil {
			return err
		}
		for _, rec := range j.Records {
			pins := maps.Clone(rec.Pins)
			if pins == nil {
				pins = map[string]string{}
			}
			pinsJSON, err := jsonv2.Marshal(pins, jsonv2.Deterministic(true))
			if err != nil {
				return fmt.Errorf("marshal journal decision pins seq=%d: %w", rec.Seq, err)
			}
			ts := normalizeNow(rec.Time).Format(fixedTimeLayout)
			entryID := fmt.Sprintf("dec-%020d", rec.Seq)
			if err := s.upsertDecisionTx(ctx, tx, entryID, rec.Seq, ts, rec.Target, rec.Mode, rec.Ref, string(pinsJSON), rec.Decision, rec.Reason); err != nil {
				return fmt.Errorf("reconcile journal decision seq=%d: %w", rec.Seq, err)
			}
		}
	}
	return s.pruneDecisionsTx(ctx, tx, "dec-%", "wal-%")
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
				FROM decision_records WHERE target_key = ? ORDER BY recorded_at DESC, entry_id DESC LIMIT ?`),
			targetKey, limit,
		)
	} else {
		rows, err = s.db.QueryContext(
			ctx,
			s.rebind(`SELECT seq, recorded_at, target_key, mode, ref, pins_json, decision, reason
				FROM decision_records ORDER BY recorded_at DESC, entry_id DESC LIMIT ?`),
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
