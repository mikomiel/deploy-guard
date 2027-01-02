package store

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/wal"
)

func TestSettleOriginsSidecarBoundsAndPrune(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "events.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	st, err := OpenSQLite(ctx, filepath.Join(dir, "state.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	head := strings.Repeat("a", 40)
	for _, target := range []string{"svc-a", "svc-b"} {
		if err := st.SaveSettleOrigin(ctx, SettleOrigin{
			TargetKey: target, Repo: "org/app#main@", HeadSHA: head, OriginAt: now, HeadSeenAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.PruneSettleOrigins(ctx, []string{"svc-a"}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := st.GetSettleOrigin(ctx, "svc-b"); err != nil || found {
		t.Fatalf("pruned target found = (%t, %v), want false", found, err)
	}
	if o, found, err := st.GetSettleOrigin(ctx, "svc-a"); err != nil || !found || o.HeadSHA != head {
		t.Fatalf("kept target = (%+v, %t, %v), want svc-a/%s", o, found, err, head)
	}

	path := filepath.Join(dir, settleOriginsFileName)
	// Oversized files fail closed on read, write, and prune.
	if err := os.WriteFile(path, []byte(strings.Repeat("x", maxSettleOriginsBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.GetSettleOrigin(ctx, "svc-a"); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized GetSettleOrigin err = %v, want exceeds error", err)
	}
	if err := st.SaveSettleOrigin(ctx, SettleOrigin{TargetKey: "svc-a", Repo: "r", HeadSHA: "h", OriginAt: now}); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized SaveSettleOrigin err = %v, want exceeds error", err)
	}
	if err := st.PruneSettleOrigins(ctx, []string{"svc-a"}); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized PruneSettleOrigins err = %v, want exceeds error", err)
	}

	// Too many entries fail closed on read.
	many := settleOriginJournal{Targets: make(map[string]settleOriginRecord, maxSettleOriginEntries+1)}
	for i := 0; i <= maxSettleOriginEntries; i++ {
		many.Targets[fmt.Sprintf("t-%04d", i)] = settleOriginRecord{
			Repo: "r", HeadSHA: "h", OriginAt: now, HeadSeenAt: now,
		}
	}
	data, err := jsonv2.Marshal(many, jsonv2.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > maxSettleOriginsBytes {
		t.Fatalf("entry-limit fixture grew to %d bytes, exceeding limit %d", len(data), maxSettleOriginsBytes)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.GetSettleOrigin(ctx, "t-0000"); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("entry-limit read err = %v, want limit error", err)
	}

	// Too many entries fail closed on write.
	bigMap := make(map[string]SettleOrigin, maxSettleOriginEntries+1)
	for i := 0; i <= maxSettleOriginEntries; i++ {
		name := fmt.Sprintf("t-%04d", i)
		bigMap[name] = SettleOrigin{TargetKey: name, Repo: "r", HeadSHA: "h", OriginAt: now, HeadSeenAt: now}
	}
	if err := writeSettleOriginsFile(path, bigMap); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("entry-limit write err = %v, want limit error", err)
	}

	// Oversized encoded content fails closed without replacing the existing file.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveSettleOrigin(ctx, SettleOrigin{TargetKey: "svc-a", Repo: "r", HeadSHA: "h", OriginAt: now}); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	huge := SettleOrigin{TargetKey: "svc-a", Repo: strings.Repeat("r", maxSettleOriginsBytes+1), HeadSHA: "h", OriginAt: now}
	if err := st.SaveSettleOrigin(ctx, huge); err == nil || !strings.Contains(err.Error(), "encode") {
		t.Fatalf("oversized SaveSettleOrigin err = %v, want encode limit error", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("failed oversized save modified sidecar")
	}
}
