package wal_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func makeFrame(payload string) []byte {
	sum := sha256.Sum256([]byte(payload))
	return []byte(hex.EncodeToString(sum[:]) + " " + payload + "\n")
}

func TestLogRoundtripModeAndIsolation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.wal")
	log, err := wal.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if info, err := os.Stat(path); err != nil {
		t.Fatalf("Stat: %v", err)
	} else if info.Mode().Perm() != 0o600 {
		t.Fatalf("file mode = %o, want 600", info.Mode().Perm())
	}

	if got := log.Events(); got == nil || len(got) != 0 {
		t.Fatalf("empty Events() = %#v, want non-nil empty slice", got)
	}

	baseTime := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	inputs := []wal.Event{
		{Time: baseTime, Kind: wal.EventClaim, RequestID: "req-1"},
		{Time: baseTime, Kind: wal.EventReserve, RequestID: "req-1", Resources: []string{"svc:b", "svc:a", "svc:b"}},
		{Time: baseTime, Kind: wal.EventStart, RequestID: "req-1"},
		{Time: baseTime, Kind: wal.EventUncertain, RequestID: "req-1", State: contract.StateUncertain, Resources: []string{"svc:b", "svc:a", "svc:b"}, Reason: "lost heartbeat"},
		{Time: baseTime, Kind: wal.EventTerminal, RequestID: "req-1", State: contract.StatePartial, Outcome: contract.OutcomeOK, UnresolvedPlans: []string{"plan-2", "plan-1"}},
		{Kind: wal.EventOverride, RequestID: "req-2", State: contract.StateFailed, Outcome: contract.OutcomeRefused, Reason: "operator override"},
	}

	ctx := context.Background()
	for i, in := range inputs {
		got, err := log.Append(ctx, in)
		if err != nil {
			t.Fatalf("Append[%d]: %v", i, err)
		}
		if got.Seq != uint64(i+1) {
			t.Fatalf("Append[%d] seq = %d, want %d", i, got.Seq, i+1)
		}
		if got.Time.IsZero() || got.Time.Location() != time.UTC {
			t.Fatalf("Append[%d] time = %v, want non-zero UTC", i, got.Time)
		}
		if in.Kind == wal.EventReserve || in.Kind == wal.EventUncertain {
			if !slices.Equal(got.Resources, []string{"svc:a", "svc:b"}) {
				t.Fatalf("%s resources = %v, want [svc:a svc:b]", in.Kind, got.Resources)
			}
			got.Resources[0] = "tampered"
		}
		if len(got.UnresolvedPlans) > 0 {
			got.UnresolvedPlans[0] = "tampered"
		}
	}

	snap := log.Events()
	if snap[1].Resources[0] != "svc:a" {
		t.Fatalf("returned Event mutation leaked into log: %v", snap[1].Resources)
	}
	snap[1].Resources[0] = "tampered-again"
	snap[4].UnresolvedPlans[0] = "tampered-again"
	if log.Events()[1].Resources[0] != "svc:a" || log.Events()[4].UnresolvedPlans[0] != "plan-2" {
		t.Fatal("Events() mutation leaked into log")
	}
	if log.LastSeq() != uint64(len(inputs)) {
		t.Fatalf("LastSeq = %d, want %d", log.LastSeq(), len(inputs))
	}

	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := log.Append(ctx, wal.Event{Kind: wal.EventClaim, RequestID: "req-3"}); !errors.Is(err, wal.ErrClosed) {
		t.Fatalf("Append after Close error = %v, want ErrClosed", err)
	}

	reopened, err := wal.Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("reopened Close: %v", err)
		}
	}()
	if reopened.LastSeq() != uint64(len(inputs)) {
		t.Fatalf("reopened LastSeq = %d, want %d", reopened.LastSeq(), len(inputs))
	}
	gotEvents := reopened.Events()
	if len(gotEvents) != len(inputs) {
		t.Fatalf("reopened len = %d, want %d", len(gotEvents), len(inputs))
	}
	if !slices.Equal(gotEvents[1].Resources, []string{"svc:a", "svc:b"}) {
		t.Fatalf("reopened reserve resources = %v", gotEvents[1].Resources)
	}
	if !slices.Equal(gotEvents[3].Resources, []string{"svc:a", "svc:b"}) {
		t.Fatalf("reopened uncertain resources = %v", gotEvents[3].Resources)
	}
	if !slices.Equal(gotEvents[4].UnresolvedPlans, []string{"plan-2", "plan-1"}) {
		t.Fatalf("reopened unresolved plans = %v", gotEvents[4].UnresolvedPlans)
	}
}

func TestOpenFailsClosedOnCorruption(t *testing.T) {
	validPayload := `{"seq":1,"time":"2026-05-01T12:00:00Z","kind":"claim","request_id":"req-1"}`
	validLine := makeFrame(validPayload)
	badChecksum := append([]byte(nil), validLine...)
	badChecksum[len(badChecksum)-3] = '2'

	cases := []struct {
		name    string
		content []byte
		wantErr error
		atEOF   bool
		line    int
	}{
		{
			name:    "checksum_mismatch",
			content: badChecksum,
			wantErr: wal.ErrChecksumMismatch,
			line:    1,
		},
		{
			name:    "mid_file_bad_json",
			content: append(slices.Clone(validLine), makeFrame(`{bad`)...),
			wantErr: wal.ErrCorruptRecord,
			line:    2,
		},
		{
			name:    "unknown_member",
			content: makeFrame(`{"seq":1,"time":"2026-05-01T12:00:00Z","kind":"claim","request_id":"req-1","extra":true}`),
			wantErr: wal.ErrCorruptRecord,
			line:    1,
		},
		{
			name:    "duplicate_key",
			content: makeFrame(`{"seq":1,"seq":1,"time":"2026-05-01T12:00:00Z","kind":"claim","request_id":"req-1"}`),
			wantErr: wal.ErrCorruptRecord,
			line:    1,
		},
		{
			name:    "uppercase_hex",
			content: []byte(strings.ToUpper(fmt.Sprintf("%x", sha256.Sum256([]byte(validPayload)))) + " " + validPayload + "\n"),
			wantErr: wal.ErrCorruptRecord,
			line:    1,
		},
		{
			name:    "truncated_eof",
			content: append(slices.Clone(validLine), bytes.TrimSuffix(makeFrame(`{"seq":2,"time":"2026-05-01T12:00:00Z","kind":"start","request_id":"req-1"}`), []byte("\n"))...),
			wantErr: wal.ErrTruncatedRecord,
			atEOF:   true,
			line:    2,
		},
		{
			name:    "sequence_gap",
			content: append(slices.Clone(validLine), makeFrame(`{"seq":3,"time":"2026-05-01T12:00:00Z","kind":"start","request_id":"req-1"}`)...),
			wantErr: wal.ErrSequenceMismatch,
			line:    2,
		},
		{
			name:    "oversized_line",
			content: append(bytes.Repeat([]byte("a"), (1<<20)+1), '\n'),
			wantErr: wal.ErrCorruptRecord,
			line:    1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "corrupt.wal")
			if err := os.WriteFile(path, tc.content, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			_, err := wal.Open(path)
			if err == nil {
				t.Fatal("Open succeeded, want error")
			}
			if !errors.Is(err, wal.ErrCorruptRecord) {
				t.Errorf("error %v does not match ErrCorruptRecord", err)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("error %v does not match %v", err, tc.wantErr)
			}
			var ce *wal.CorruptError
			if !errors.As(err, &ce) {
				t.Fatalf("error %T is not *wal.CorruptError", err)
			}
			if ce.Line != tc.line || ce.AtEOF != tc.atEOF {
				t.Errorf("CorruptError = {Line:%d AtEOF:%t}, want {Line:%d AtEOF:%t}", ce.Line, ce.AtEOF, tc.line, tc.atEOF)
			}
		})
	}
}

func TestAppendCanceledContextAndConcurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent.wal")
	log, err := wal.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := log.Append(canceled, wal.Event{Kind: wal.EventClaim, RequestID: "req-canceled"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Append error = %v, want context.Canceled", err)
	}
	if log.LastSeq() != 0 {
		t.Fatalf("LastSeq after canceled Append = %d, want 0", log.LastSeq())
	}

	const workers = 8
	const perWorker = 5
	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range perWorker {
				_, err := log.Append(context.Background(), wal.Event{
					Kind:      wal.EventClaim,
					RequestID: fmt.Sprintf("req-%d-%d", id, j),
				})
				if err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Append: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := wal.Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("reopened Close: %v", err)
		}
	}()
	const total = workers * perWorker
	if reopened.LastSeq() != total {
		t.Fatalf("LastSeq = %d, want %d", reopened.LastSeq(), total)
	}
	for i, ev := range reopened.Events() {
		if ev.Seq != uint64(i+1) {
			t.Fatalf("event[%d].Seq = %d, want %d", i, ev.Seq, i+1)
		}
	}
}

func FuzzParseRecord(f *testing.F) {
	f.Add(makeFrame(`{"seq":1,"time":"2026-05-01T12:00:00Z","kind":"claim","request_id":"req-1"}`))
	f.Add(makeFrame(`{"seq":1,"time":"2026-05-01T12:00:00Z","kind":"enqueue","request_id":"req-1","state":"queued","resources":["host:a"],"request_meta":{"caller_id":"c1","idempotency_key":"k1","class":"deploy","operation":"deploy","target_key":"svc"}}`))
	f.Add(makeFrame(`{"seq":2,"time":"2026-05-01T12:00:00Z","kind":"join","request_id":"req-1","caller":{"caller_id":"c2","idempotency_key":"k2"}}`))
	f.Add(makeFrame(`{"seq":2,"time":"2026-05-01T12:00:00Z","kind":"approve","request_id":"req-1"}`))
	f.Add(makeFrame(`{"seq":2,"time":"2026-05-01T12:00:00Z","kind":"cancel_caller","request_id":"req-1","caller":{"caller_id":"c1","idempotency_key":"k1"},"state":"canceled","outcome":"canceled"}`))
	f.Add(makeFrame(`{"seq":2,"time":"2026-05-01T12:00:00Z","kind":"reserve","request_id":"req-1","resources":["a","b"]}`))
	f.Add(makeFrame(`{"seq":3,"time":"2026-05-01T12:00:00Z","kind":"terminal","request_id":"req-1","state":"succeeded","outcome":"ok"}`))
	f.Add(makeFrame(`{"seq":3,"time":"2026-05-01T12:00:00Z","kind":"terminal","request_id":"req-1","state":"superseded","outcome":"canceled","superseded_by":"req-2"}`))
	f.Add(makeFrame(`{"seq":4,"time":"2026-05-01T12:00:00Z","kind":"record_hold","request_id":"","target_key":"svc","deploy_ref":"ref-1","reason":"rollback"}`))
	f.Add(makeFrame(`{"seq":5,"time":"2026-05-01T12:00:00Z","kind":"clear_hold","request_id":"","target_key":"svc","deploy_ref":"ref-1"}`))
	f.Add([]byte("not-a-valid-frame\n"))
	f.Add(bytes.TrimSuffix(makeFrame(`{"seq":1,"time":"2026-05-01T12:00:00Z","kind":"claim","request_id":"req-1"}`), []byte("\n")))
	f.Add(makeFrame(`{"seq":1,"time":"2026-05-01T12:00:00Z","kind":"claim","request_id":"req-1","unknown":1}`))
	f.Add(makeFrame(`{"seq":1,"time":"2026-05-01T12:00:00Z","kind":"cancel_caller","request_id":"req-1","caller":{"caller_id":"c1","idempotency_key":"k1","canceled":true}}`))

	f.Fuzz(func(t *testing.T, data []byte) {
		ev, err := wal.ParseRecord(data)
		if err != nil {
			return
		}
		requestless := ev.Kind == wal.EventRecordHold || ev.Kind == wal.EventClearHold ||
			ev.Kind == wal.EventSavePlan || ev.Kind == wal.EventSettleOrigin ||
			ev.Kind == wal.EventClearSettleOrigin || ev.Kind == wal.EventRecordDecision
		badReqID := !requestless && ev.RequestID == ""
		if ev.Seq == 0 || ev.Time.IsZero() || !ev.Kind.Valid() || badReqID || (ev.Kind == wal.EventClearHold && ev.RequestID != "") {
			t.Fatalf("accepted invalid event: %+v", ev)
		}
	})
}

func TestRequestMetaRoundtripAndValidation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "meta.wal")
	log, err := wal.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	meta := &wal.RequestMetadata{
		CallerID:        "c-1",
		IdempotencyKey:  "k-1",
		Class:           contract.ClassDeploy,
		Operation:       "deploy-app",
		TargetKey:       "svc-alpha",
		JoinKey:         "join-1",
		CallerDeployRef: "ref-caller",
		Callers: []wal.CallerRecord{
			{CallerID: "c-1", IdempotencyKey: "k-1", Canceled: true},
			{CallerID: "c-2", IdempotencyKey: "k-2"},
		},
	}
	got, err := log.Append(ctx, wal.Event{Kind: wal.EventClaim, RequestID: "req-meta", RequestMeta: meta})
	if err != nil {
		t.Fatalf("Append valid RequestMeta: %v", err)
	}
	// Mutating caller input or returned event must not leak into log state.
	meta.Callers[0].CallerID = "mutated"
	got.RequestMeta.Callers[1].CallerID = "mutated-2"

	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := wal.Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	evs := reopened.Events()
	if len(evs) != 1 || evs[0].RequestMeta == nil {
		t.Fatalf("reopened events = %+v", evs)
	}
	rm := evs[0].RequestMeta
	if rm.CallerID != "c-1" || rm.Operation != "deploy-app" || rm.TargetKey != "svc-alpha" ||
		rm.JoinKey != "join-1" || rm.CallerDeployRef != "ref-caller" ||
		len(rm.Callers) != 2 || rm.Callers[0].CallerID != "c-1" || !rm.Callers[0].Canceled || rm.Callers[1].CallerID != "c-2" {
		t.Fatalf("unexpected reopened RequestMeta: %+v", rm)
	}

	tooLong := strings.Repeat("x", 4097)
	badCases := []struct {
		name string
		ev   wal.Event
	}{
		{
			name: "on_start",
			ev: wal.Event{Kind: wal.EventStart, RequestID: "req-bad", RequestMeta: &wal.RequestMetadata{
				CallerID: "c", IdempotencyKey: "k", Class: contract.ClassDeploy, Operation: "op", TargetKey: "t",
			}},
		},
		{
			name: "missing_operation",
			ev: wal.Event{Kind: wal.EventClaim, RequestID: "req-bad", RequestMeta: &wal.RequestMetadata{
				CallerID: "c", IdempotencyKey: "k", Class: contract.ClassDeploy, TargetKey: "t",
			}},
		},
		{
			name: "invalid_class",
			ev: wal.Event{Kind: wal.EventClaim, RequestID: "req-bad", RequestMeta: &wal.RequestMetadata{
				CallerID: "c", IdempotencyKey: "k", Class: contract.RequestClass("nope"), Operation: "op", TargetKey: "t",
			}},
		},
		{
			name: "duplicate_caller",
			ev: wal.Event{Kind: wal.EventClaim, RequestID: "req-bad", RequestMeta: &wal.RequestMetadata{
				CallerID: "c", IdempotencyKey: "k", Class: contract.ClassDeploy, Operation: "op", TargetKey: "t",
				Callers: []wal.CallerRecord{{CallerID: "c", IdempotencyKey: "k"}, {CallerID: "c", IdempotencyKey: "k"}},
			}},
		},
		{
			name: "control_char_caller",
			ev: wal.Event{Kind: wal.EventClaim, RequestID: "req-bad", RequestMeta: &wal.RequestMetadata{
				CallerID: "c\n1", IdempotencyKey: "k", Class: contract.ClassDeploy, Operation: "op", TargetKey: "t",
			}},
		},
		{
			name: "oversized_target",
			ev: wal.Event{Kind: wal.EventClaim, RequestID: "req-bad", RequestMeta: &wal.RequestMetadata{
				CallerID: "c", IdempotencyKey: "k", Class: contract.ClassDeploy, Operation: "op", TargetKey: tooLong,
			}},
		},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := reopened.Append(ctx, tc.ev); !errors.Is(err, wal.ErrInvalidEvent) {
				t.Fatalf("Append(%s) err = %v, want ErrInvalidEvent", tc.name, err)
			}
		})
	}
}

func TestPreClaimEventsRoundtripAndValidation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "preclaim.wal")
	log, err := wal.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	baseTime := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	notBeforeLocal := time.Date(2026, 6, 1, 12, 30, 0, 0, time.FixedZone("UTC+2", 2*3600))
	wantNotBefore := notBeforeLocal.UTC()

	caller2 := &wal.CallerRecord{CallerID: "c-2", IdempotencyKey: "k-2"}
	enqMeta := &wal.RequestMetadata{
		CallerID:        "c-1",
		IdempotencyKey:  "k-1",
		Class:           contract.ClassDeploy,
		Operation:       "deploy-app",
		TargetKey:       "svc-alpha",
		JoinKey:         "join-alpha",
		CallerDeployRef: "ref-1",
		NotBefore:       notBeforeLocal,
		Callers:         []wal.CallerRecord{{CallerID: "c-1", IdempotencyKey: "k-1"}},
	}
	events := []wal.Event{
		{Time: baseTime, Kind: wal.EventEnqueue, RequestID: "req-1", State: contract.StateWaitingApproval, Resources: []string{"svc:b", "svc:a", "svc:b"}, RequestMeta: enqMeta},
		{Time: baseTime, Kind: wal.EventApprove, RequestID: "req-1"},
		{Time: baseTime, Kind: wal.EventJoin, RequestID: "req-1", Caller: caller2},
		{Time: baseTime, Kind: wal.EventCancelCaller, RequestID: "req-1", Caller: &wal.CallerRecord{CallerID: "c-1", IdempotencyKey: "k-1"}},
		{Time: baseTime, Kind: wal.EventCancelCaller, RequestID: "req-1", Caller: caller2, State: contract.StateCanceled, Outcome: contract.OutcomeCanceled},
		{Time: baseTime, Kind: wal.EventTerminal, RequestID: "req-2", State: contract.StateSuperseded, Outcome: contract.OutcomeCanceled, SupersededBy: "req-3", Reason: "replaced"},
	}

	var appended []wal.Event
	for i, ev := range events {
		got, err := log.Append(ctx, ev)
		if err != nil {
			t.Fatalf("Append[%d]: %v", i, err)
		}
		appended = append(appended, got)
	}
	// Mutating caller pointers and returned values must not leak into the log.
	caller2.CallerID = "tampered-input"
	enqMeta.CallerID = "tampered-meta"
	appended[2].Caller.CallerID = "tampered-returned"
	appended[0].Resources[0] = "tampered-res"

	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := wal.Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	got := reopened.Events()
	if len(got) != len(events) {
		t.Fatalf("len(events) = %d, want %d", len(got), len(events))
	}
	if !slices.Equal(got[0].Resources, []string{"svc:a", "svc:b"}) ||
		got[0].RequestMeta.CallerID != "c-1" ||
		!got[0].RequestMeta.NotBefore.Equal(wantNotBefore) ||
		got[0].RequestMeta.NotBefore.Location() != time.UTC {
		t.Fatalf("unexpected reopened enqueue: %+v (%+v)", got[0], got[0].RequestMeta)
	}
	if got[2].Caller == nil || got[2].Caller.CallerID != "c-2" || got[2].Caller.IdempotencyKey != "k-2" {
		t.Fatalf("unexpected reopened join caller: %+v", got[2].Caller)
	}
	if got[4].State != contract.StateCanceled || got[4].Outcome != contract.OutcomeCanceled || got[4].Caller.CallerID != "c-2" {
		t.Fatalf("unexpected reopened final cancel: %+v", got[4])
	}
	if got[5].SupersededBy != "req-3" || got[5].State != contract.StateSuperseded {
		t.Fatalf("unexpected reopened superseded terminal: %+v", got[5])
	}

	validMeta := func() *wal.RequestMetadata {
		return &wal.RequestMetadata{
			CallerID: "c-1", IdempotencyKey: "k-1", Class: contract.ClassDeploy, Operation: "op", TargetKey: "t",
		}
	}
	badCases := []struct {
		name string
		ev   wal.Event
	}{
		{"enqueue_missing_meta", wal.Event{Kind: wal.EventEnqueue, RequestID: "r", State: contract.StateQueued, Resources: []string{"h:a"}}},
		{"enqueue_missing_resources", wal.Event{Kind: wal.EventEnqueue, RequestID: "r", State: contract.StateQueued, RequestMeta: validMeta()}},
		{"enqueue_bad_state", wal.Event{Kind: wal.EventEnqueue, RequestID: "r", State: contract.StateRunning, Resources: []string{"h:a"}, RequestMeta: validMeta()}},
		{"enqueue_with_outcome", wal.Event{Kind: wal.EventEnqueue, RequestID: "r", State: contract.StateQueued, Outcome: contract.OutcomeOK, Resources: []string{"h:a"}, RequestMeta: validMeta()}},
		{"enqueue_with_reason", wal.Event{Kind: wal.EventEnqueue, RequestID: "r", State: contract.StateQueued, Reason: "x", Resources: []string{"h:a"}, RequestMeta: validMeta()}},
		{"enqueue_with_plans", wal.Event{Kind: wal.EventEnqueue, RequestID: "r", State: contract.StateQueued, UnresolvedPlans: []string{"p"}, Resources: []string{"h:a"}, RequestMeta: validMeta()}},
		{"enqueue_mismatched_callers", wal.Event{Kind: wal.EventEnqueue, RequestID: "r", State: contract.StateQueued, Resources: []string{"h:a"}, RequestMeta: &wal.RequestMetadata{
			CallerID: "c-1", IdempotencyKey: "k-1", Class: contract.ClassDeploy, Operation: "op", TargetKey: "t",
			Callers: []wal.CallerRecord{{CallerID: "c-2", IdempotencyKey: "k-2"}},
		}}},
		{"enqueue_canceled_primary_caller", wal.Event{Kind: wal.EventEnqueue, RequestID: "r", State: contract.StateQueued, Resources: []string{"h:a"}, RequestMeta: &wal.RequestMetadata{
			CallerID: "c-1", IdempotencyKey: "k-1", Class: contract.ClassDeploy, Operation: "op", TargetKey: "t",
			Callers: []wal.CallerRecord{{CallerID: "c-1", IdempotencyKey: "k-1", Canceled: true}},
		}}},
		{"join_missing_caller", wal.Event{Kind: wal.EventJoin, RequestID: "r"}},
		{"join_caller_canceled", wal.Event{Kind: wal.EventJoin, RequestID: "r", Caller: &wal.CallerRecord{CallerID: "c", IdempotencyKey: "k", Canceled: true}}},
		{"join_with_state", wal.Event{Kind: wal.EventJoin, RequestID: "r", Caller: &wal.CallerRecord{CallerID: "c", IdempotencyKey: "k"}, State: contract.StateQueued}},
		{"join_with_resources", wal.Event{Kind: wal.EventJoin, RequestID: "r", Caller: &wal.CallerRecord{CallerID: "c", IdempotencyKey: "k"}, Resources: []string{"h:a"}}},
		{"approve_with_state", wal.Event{Kind: wal.EventApprove, RequestID: "r", State: contract.StateQueued}},
		{"approve_with_resources", wal.Event{Kind: wal.EventApprove, RequestID: "r", Resources: []string{"h:a"}}},
		{"cancel_missing_caller", wal.Event{Kind: wal.EventCancelCaller, RequestID: "r"}},
		{"cancel_caller_canceled_flag", wal.Event{Kind: wal.EventCancelCaller, RequestID: "r", Caller: &wal.CallerRecord{CallerID: "c", IdempotencyKey: "k", Canceled: true}}},
		{"cancel_partial_with_outcome", wal.Event{Kind: wal.EventCancelCaller, RequestID: "r", Caller: &wal.CallerRecord{CallerID: "c", IdempotencyKey: "k"}, Outcome: contract.OutcomeCanceled}},
		{"cancel_final_wrong_outcome", wal.Event{Kind: wal.EventCancelCaller, RequestID: "r", Caller: &wal.CallerRecord{CallerID: "c", IdempotencyKey: "k"}, State: contract.StateCanceled, Outcome: contract.OutcomeRefused}},
		{"cancel_wrong_state", wal.Event{Kind: wal.EventCancelCaller, RequestID: "r", Caller: &wal.CallerRecord{CallerID: "c", IdempotencyKey: "k"}, State: contract.StateFailed, Outcome: contract.OutcomeCanceled}},
		{"cancel_with_resources", wal.Event{Kind: wal.EventCancelCaller, RequestID: "r", Caller: &wal.CallerRecord{CallerID: "c", IdempotencyKey: "k"}, Resources: []string{"h:a"}}},
		{"superseded_missing_by", wal.Event{Kind: wal.EventTerminal, RequestID: "r", State: contract.StateSuperseded, Outcome: contract.OutcomeCanceled}},
		{"superseded_self", wal.Event{Kind: wal.EventTerminal, RequestID: "r", State: contract.StateSuperseded, Outcome: contract.OutcomeCanceled, SupersededBy: "r"}},
		{"superseded_by_on_failed", wal.Event{Kind: wal.EventTerminal, RequestID: "r", State: contract.StateFailed, Outcome: contract.OutcomeCanceled, SupersededBy: "r2"}},
		{"caller_on_claim", wal.Event{Kind: wal.EventClaim, RequestID: "r", Caller: &wal.CallerRecord{CallerID: "c", IdempotencyKey: "k"}}},
		{"resources_on_start", wal.Event{Kind: wal.EventStart, RequestID: "r", Resources: []string{"h:a"}}},
		{"meta_on_approve", wal.Event{Kind: wal.EventApprove, RequestID: "r", RequestMeta: validMeta()}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := reopened.Append(ctx, tc.ev); !errors.Is(err, wal.ErrInvalidEvent) {
				t.Fatalf("Append(%s) err = %v, want ErrInvalidEvent", tc.name, err)
			}
		})
	}
}
