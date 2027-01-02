package store

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

const (
	settleOriginsFileName  = "settle_origins.json"
	maxSettleOriginsBytes  = 256 << 10
	maxSettleOriginEntries = 1024
)

// SettleOrigin durably tracks trusted daemon-observed timestamps for an
// undeployed forge ref span across restarts, page slides, and force-pushes.
// OriginAt is when the undeployed span was first observed; HeadSeenAt is when
// the current HeadSHA was first observed (neither trusts Git committer.date).
//
// Settle origins live only in a bounded atomic sidecar (<wal_dir>/settle_origins.json)
// next to the WAL, with no WAL events and no database table.
type SettleOrigin struct {
	TargetKey  string
	Repo       string
	HeadSHA    string
	OriginAt   time.Time
	HeadSeenAt time.Time
}

type settleOriginRecord struct {
	Repo       string    `json:"repo"`
	HeadSHA    string    `json:"head_sha"`
	OriginAt   time.Time `json:"origin_at"`
	HeadSeenAt time.Time `json:"head_seen_at"`
}

type settleOriginJournal struct {
	Targets map[string]settleOriginRecord `json:"targets"`
}

func (s *Store) settleOriginsPath() (string, error) {
	if s.wal == nil || s.wal.Path() == "" {
		return "", fmt.Errorf("%w: settle origins require a WAL file path", ErrWALRequired)
	}
	return filepath.Join(filepath.Dir(s.wal.Path()), settleOriginsFileName), nil
}

func readSettleOriginsFile(path string) (map[string]SettleOrigin, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]SettleOrigin{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read settle origins %s: %w", path, err)
	}
	data, readErr := io.ReadAll(io.LimitReader(f, maxSettleOriginsBytes+1))
	closeErr := f.Close()
	if readErr != nil {
		return nil, fmt.Errorf("read settle origins %s: %w", path, readErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close settle origins %s: %w", path, closeErr)
	}
	if len(data) > maxSettleOriginsBytes {
		return nil, fmt.Errorf("settle origins %s exceeds %d bytes", path, maxSettleOriginsBytes)
	}
	if trimmed := bytes.TrimSpace(data); len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("decode settle origins %s: expected JSON object", path)
	}
	var j settleOriginJournal
	if err := jsonv2.Unmarshal(data, &j, jsonv2.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("decode settle origins %s: %w", path, err)
	}
	if j.Targets == nil {
		return nil, fmt.Errorf("decode settle origins %s: missing targets object", path)
	}
	if len(j.Targets) > maxSettleOriginEntries {
		return nil, fmt.Errorf("settle origins %s has %d entries, limit %d", path, len(j.Targets), maxSettleOriginEntries)
	}
	out := make(map[string]SettleOrigin, len(j.Targets))
	for target, rec := range j.Targets {
		if err := requireNonEmptyTrimmed("target_key", target); err != nil {
			return nil, fmt.Errorf("validate settle origins %s: %w", path, err)
		}
		if err := requireNonEmptyTrimmed("repo", rec.Repo); err != nil {
			return nil, fmt.Errorf("validate settle origins %s: %w", path, err)
		}
		if err := requireNonEmptyTrimmed("head_sha", rec.HeadSHA); err != nil {
			return nil, fmt.Errorf("validate settle origins %s: %w", path, err)
		}
		if rec.OriginAt.IsZero() {
			return nil, fmt.Errorf("validate settle origins %s: target %q has zero origin_at", path, target)
		}
		if rec.HeadSeenAt.IsZero() {
			return nil, fmt.Errorf("validate settle origins %s: target %q has zero head_seen_at", path, target)
		}
		out[target] = SettleOrigin{
			TargetKey:  target,
			Repo:       rec.Repo,
			HeadSHA:    rec.HeadSHA,
			OriginAt:   rec.OriginAt.UTC(),
			HeadSeenAt: rec.HeadSeenAt.UTC(),
		}
	}
	return out, nil
}

func writeSettleOriginsFile(path string, origins map[string]SettleOrigin) error {
	if len(origins) > maxSettleOriginEntries {
		return fmt.Errorf("settle origins %s has %d entries, limit %d", path, len(origins), maxSettleOriginEntries)
	}
	j := settleOriginJournal{Targets: make(map[string]settleOriginRecord, len(origins))}
	for target, o := range origins {
		j.Targets[target] = settleOriginRecord{
			Repo:       o.Repo,
			HeadSHA:    o.HeadSHA,
			OriginAt:   o.OriginAt.UTC(),
			HeadSeenAt: o.HeadSeenAt.UTC(),
		}
	}
	data, err := jsonv2.Marshal(j, jsonv2.Deterministic(true))
	if err != nil {
		return fmt.Errorf("encode settle origins: %w", err)
	}
	if len(data) > maxSettleOriginsBytes {
		return fmt.Errorf("settle origins %s encode %d bytes, limit %d", path, len(data), maxSettleOriginsBytes)
	}
	if err := writeFileAtomic(path, settleOriginsFileName+".tmp.*", data); err != nil {
		return fmt.Errorf("write settle origins %s: %w", path, err)
	}
	return nil
}

// GetSettleOrigin returns the persisted settle origin for targetKey, if any.
// A missing sidecar means no known origin, so the settle timer starts again.
// An unreadable, corrupt, or oversized sidecar fails closed with a clear error.
func (s *Store) GetSettleOrigin(ctx context.Context, targetKey string) (SettleOrigin, bool, error) {
	if err := ctx.Err(); err != nil {
		return SettleOrigin{}, false, err
	}
	if err := requireNonEmptyTrimmed("target_key", targetKey); err != nil {
		return SettleOrigin{}, false, err
	}
	path, err := s.settleOriginsPath()
	if err != nil {
		return SettleOrigin{}, false, err
	}
	origins, err := readSettleOriginsFile(path)
	if err != nil {
		return SettleOrigin{}, false, err
	}
	o, ok := origins[targetKey]
	return o, ok, nil
}

// SaveSettleOrigin atomically writes a daemon-observed settle origin to the
// bounded sidecar next to the WAL. It appends no WAL events and writes no DB rows.
func (s *Store) SaveSettleOrigin(ctx context.Context, o SettleOrigin) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("target_key", o.TargetKey); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("repo", o.Repo); err != nil {
		return err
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
	path, err := s.settleOriginsPath()
	if err != nil {
		return err
	}
	origins, err := readSettleOriginsFile(path)
	if err != nil {
		return err
	}
	if cur, ok := origins[o.TargetKey]; ok &&
		cur.Repo == o.Repo && cur.HeadSHA == o.HeadSHA &&
		cur.OriginAt.Equal(at) && cur.HeadSeenAt.Equal(seenAt) {
		return nil
	}
	if _, exists := origins[o.TargetKey]; !exists && len(origins) >= maxSettleOriginEntries {
		return fmt.Errorf("settle origins %s entry limit %d reached", path, maxSettleOriginEntries)
	}
	origins[o.TargetKey] = SettleOrigin{
		TargetKey:  o.TargetKey,
		Repo:       o.Repo,
		HeadSHA:    o.HeadSHA,
		OriginAt:   at,
		HeadSeenAt: seenAt,
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeSettleOriginsFile(path, origins)
}

// ClearSettleOrigin removes any persisted settle origin for targetKey from the
// bounded sidecar next to the WAL. A missing sidecar is a no-op.
func (s *Store) ClearSettleOrigin(ctx context.Context, targetKey string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := requireNonEmptyTrimmed("target_key", targetKey); err != nil {
		return err
	}
	path, err := s.settleOriginsPath()
	if err != nil {
		return err
	}
	origins, err := readSettleOriginsFile(path)
	if err != nil {
		return err
	}
	if _, ok := origins[targetKey]; !ok {
		return nil
	}
	delete(origins, targetKey)
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeSettleOriginsFile(path, origins)
}

// PruneSettleOrigins removes sidecar entries for targets that are no longer in
// activeTargets, keeping the bounded sidecar aligned with current configuration.
func (s *Store) PruneSettleOrigins(ctx context.Context, activeTargets []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := s.settleOriginsPath()
	if err != nil {
		return err
	}
	origins, err := readSettleOriginsFile(path)
	if err != nil {
		return err
	}
	keep := make(map[string]struct{}, len(activeTargets))
	for _, target := range activeTargets {
		if err := requireNonEmptyTrimmed("target_key", target); err != nil {
			return err
		}
		keep[target] = struct{}{}
	}
	changed := false
	for target := range origins {
		if _, ok := keep[target]; !ok {
			delete(origins, target)
			changed = true
		}
	}
	if !changed {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeSettleOriginsFile(path, origins)
}
