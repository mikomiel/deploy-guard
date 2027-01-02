// Package wal implements a checksummed, append-only JSONL write-ahead log.
package wal

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

const (
	maxLineBytes     = 1 << 20
	maxMetaTextBytes = 4096
	maxPlanJSONBytes = 512 << 10
	hexChecksumLen   = 64
	walFileMode      = 0o600
)

var (
	ErrClosed           = errors.New("wal is closed")
	ErrInvalidEvent     = errors.New("invalid wal event")
	ErrCorruptRecord    = errors.New("corrupt wal record")
	ErrChecksumMismatch = errors.New("wal checksum mismatch")
	ErrTruncatedRecord  = errors.New("truncated wal record")
	ErrSequenceMismatch = errors.New("wal sequence mismatch")
)

// CorruptError locates a corrupt or truncated frame during replay.
type CorruptError struct {
	Line   int
	Offset int64
	AtEOF  bool
	Err    error
}

func (e *CorruptError) Error() string {
	return fmt.Sprintf("wal line %d (offset %d, at_eof=%t): %v", e.Line, e.Offset, e.AtEOF, e.Err)
}

func (e *CorruptError) Unwrap() error {
	return e.Err
}

// EventKind identifies a WAL event type.
type EventKind string

const (
	EventEnqueue           EventKind = "enqueue"
	EventJoin              EventKind = "join"
	EventApprove           EventKind = "approve"
	EventCancelCaller      EventKind = "cancel_caller"
	EventClaim             EventKind = "claim"
	EventReserve           EventKind = "reserve"
	EventStart             EventKind = "start"
	EventUncertain         EventKind = "uncertain"
	EventTerminal          EventKind = "terminal"
	EventOverride          EventKind = "override"
	EventRecordHold        EventKind = "record_hold"
	EventClearHold         EventKind = "clear_hold"
	EventSavePlan          EventKind = "save_plan"
	EventSettleOrigin      EventKind = "settle_origin"
	EventClearSettleOrigin EventKind = "clear_settle_origin"
	EventRecordDecision    EventKind = "record_decision"
)

// Valid reports whether k is a recognized event kind.
func (k EventKind) Valid() bool {
	switch k {
	case EventEnqueue, EventJoin, EventApprove, EventCancelCaller,
		EventClaim, EventReserve, EventStart, EventUncertain, EventTerminal, EventOverride,
		EventRecordHold, EventClearHold, EventSavePlan, EventSettleOrigin, EventClearSettleOrigin, EventRecordDecision:
		return true
	default:
		return false
	}
}

// CallerRecord records one caller association captured at claim time.
type CallerRecord struct {
	CallerID       string `json:"caller_id"`
	IdempotencyKey string `json:"idempotency_key"`
	Canceled       bool   `json:"canceled,omitzero"`
}

// DecisionPayload embeds a trigger enqueue decision inside EventEnqueue so
// request creation and its enqueue audit record share a single atomic WAL event.
type DecisionPayload struct {
	Mode     string            `json:"mode"`
	Pins     map[string]string `json:"pins,omitzero"`
	Decision string            `json:"decision"`
	Reason   string            `json:"reason,omitzero"`
}

// RequestMetadata preserves full request and caller metadata on EventEnqueue
// and EventClaim so failover synthesis onto an empty standby retains queue
// ordering, idempotency, and routing data.
type RequestMetadata struct {
	CallerID        string                `json:"caller_id"`
	IdempotencyKey  string                `json:"idempotency_key"`
	Class           contract.RequestClass `json:"class"`
	Operation       string                `json:"operation"`
	TargetKey       string                `json:"target_key"`
	JoinKey         string                `json:"join_key,omitzero"`
	CallerDeployRef string                `json:"caller_deploy_ref,omitzero"`
	NotBefore       time.Time             `json:"not_before,omitzero"`
	Callers         []CallerRecord        `json:"callers,omitzero"`
	Decision        *DecisionPayload      `json:"decision,omitzero"`
}

// Event is a single committed WAL entry.
type Event struct {
	Seq               uint64                `json:"seq"`
	Time              time.Time             `json:"time"`
	Kind              EventKind             `json:"kind"`
	RequestID         string                `json:"request_id"`
	State             contract.RequestState `json:"state,omitzero"`
	Outcome           contract.Outcome      `json:"outcome,omitzero"`
	TargetKey         string                `json:"target_key,omitzero"`
	DeployRef         string                `json:"deploy_ref,omitzero"`
	SupersededBy      string                `json:"superseded_by,omitzero"`
	LatchFailedDeploy bool                  `json:"latch_failed_deploy,omitzero"`
	RequestMeta       *RequestMetadata      `json:"request_meta,omitzero"`
	Caller            *CallerRecord         `json:"caller,omitzero"`
	Resources         []string              `json:"resources,omitzero"`
	Reason            string                `json:"reason,omitzero"`
	UnresolvedPlans   []string              `json:"unresolved_plans,omitzero"`
	PlanJSON          string                `json:"plan_json,omitzero"`
}

func cloneRequestMeta(m *RequestMetadata) *RequestMetadata {
	if m == nil {
		return nil
	}
	cp := *m
	cp.Callers = slices.Clone(m.Callers)
	if m.Decision != nil {
		d := *m.Decision
		d.Pins = maps.Clone(m.Decision.Pins)
		cp.Decision = &d
	}
	return &cp
}

func cloneEvent(ev Event) Event {
	ev.RequestMeta = cloneRequestMeta(ev.RequestMeta)
	if ev.Caller != nil {
		cp := *ev.Caller
		ev.Caller = &cp
	}
	ev.Resources = slices.Clone(ev.Resources)
	ev.UnresolvedPlans = slices.Clone(ev.UnresolvedPlans)
	return ev
}

func validRequestID(id string) bool {
	if id == "" {
		return false
	}
	for _, r := range id {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validOptionalText(s string) bool {
	if s == "" {
		return true
	}
	return len(s) <= maxMetaTextBytes && strings.TrimSpace(s) == s && !strings.ContainsFunc(s, unicode.IsControl)
}

func validateEvent(ev Event, requireCanonical bool) error {
	if ev.Seq == 0 {
		return fmt.Errorf("%w: seq must be > 0", ErrInvalidEvent)
	}
	if ev.Time.IsZero() {
		return fmt.Errorf("%w: time must be set", ErrInvalidEvent)
	}
	if !ev.Kind.Valid() {
		return fmt.Errorf("%w: unknown kind %q", ErrInvalidEvent, ev.Kind)
	}
	switch ev.Kind {
	case EventRecordHold:
		if ev.RequestID != "" && !validRequestID(ev.RequestID) {
			return fmt.Errorf("%w: invalid request_id %q", ErrInvalidEvent, ev.RequestID)
		}
	case EventClearHold, EventSavePlan, EventSettleOrigin, EventClearSettleOrigin, EventRecordDecision:
		if ev.RequestID != "" {
			return fmt.Errorf("%w: %s must not set request_id %q", ErrInvalidEvent, ev.Kind, ev.RequestID)
		}
	default:
		if !validRequestID(ev.RequestID) {
			return fmt.Errorf("%w: invalid request_id %q", ErrInvalidEvent, ev.RequestID)
		}
	}
	if !validOptionalText(ev.TargetKey) {
		return fmt.Errorf("%w: invalid target_key %q", ErrInvalidEvent, ev.TargetKey)
	}
	if !validOptionalText(ev.DeployRef) {
		return fmt.Errorf("%w: invalid deploy_ref %q", ErrInvalidEvent, ev.DeployRef)
	}
	if (ev.TargetKey != "" || ev.DeployRef != "") &&
		ev.Kind != EventReserve && ev.Kind != EventStart && ev.Kind != EventUncertain && ev.Kind != EventTerminal &&
		ev.Kind != EventRecordHold && ev.Kind != EventClearHold && ev.Kind != EventSavePlan &&
		ev.Kind != EventSettleOrigin && ev.Kind != EventClearSettleOrigin && ev.Kind != EventRecordDecision {
		return fmt.Errorf("%w: target_key/deploy_ref not allowed on %q", ErrInvalidEvent, ev.Kind)
	}
	if ev.PlanJSON != "" && ev.Kind != EventSavePlan && ev.Kind != EventRecordDecision {
		return fmt.Errorf("%w: plan_json only allowed on %q or %q", ErrInvalidEvent, EventSavePlan, EventRecordDecision)
	}
	if ev.DeployRef != "" && ev.TargetKey == "" {
		return fmt.Errorf("%w: deploy_ref requires target_key", ErrInvalidEvent)
	}
	if ev.SupersededBy != "" {
		if !validOptionalText(ev.SupersededBy) {
			return fmt.Errorf("%w: invalid superseded_by %q", ErrInvalidEvent, ev.SupersededBy)
		}
		if ev.SupersededBy == ev.RequestID {
			return fmt.Errorf("%w: superseded_by equals request_id %q", ErrInvalidEvent, ev.RequestID)
		}
		if ev.Kind != EventTerminal || ev.State != contract.StateSuperseded {
			return fmt.Errorf("%w: superseded_by only allowed on terminal superseded event", ErrInvalidEvent)
		}
	}
	if ev.Kind == EventTerminal && ev.State == contract.StateSuperseded && ev.SupersededBy == "" {
		return fmt.Errorf("%w: terminal superseded event requires superseded_by", ErrInvalidEvent)
	}
	if ev.LatchFailedDeploy {
		if ev.Kind != EventTerminal {
			return fmt.Errorf("%w: latch_failed_deploy requires terminal event", ErrInvalidEvent)
		}
		if ev.TargetKey == "" || ev.DeployRef == "" {
			return fmt.Errorf("%w: latch_failed_deploy requires target_key and deploy_ref", ErrInvalidEvent)
		}
		if ev.State != contract.StateFailed && ev.State != contract.StatePartial {
			return fmt.Errorf("%w: latch_failed_deploy requires failed or partial state, got %q", ErrInvalidEvent, ev.State)
		}
	}
	if ev.RequestMeta != nil {
		if ev.Kind != EventEnqueue && ev.Kind != EventClaim {
			return fmt.Errorf("%w: request_meta only allowed on %q or %q, got %q", ErrInvalidEvent, EventEnqueue, EventClaim, ev.Kind)
		}
		if err := validateRequestMeta(ev.RequestMeta); err != nil {
			return err
		}
	}
	if ev.Caller != nil {
		if ev.Kind != EventJoin && ev.Kind != EventCancelCaller {
			return fmt.Errorf("%w: caller only allowed on %q or %q, got %q", ErrInvalidEvent, EventJoin, EventCancelCaller, ev.Kind)
		}
		if err := validateCallerRecord(*ev.Caller); err != nil {
			return err
		}
		if ev.Caller.Canceled {
			return fmt.Errorf("%w: caller.canceled must be false on %q", ErrInvalidEvent, ev.Kind)
		}
	}
	if len(ev.Resources) > 0 {
		if ev.Kind != EventEnqueue && ev.Kind != EventReserve && ev.Kind != EventUncertain {
			return fmt.Errorf("%w: resources not allowed on %q", ErrInvalidEvent, ev.Kind)
		}
		if requireCanonical {
			canon, err := contract.CanonicalResources(ev.Resources...)
			if err != nil {
				return fmt.Errorf("%w: %w", ErrInvalidEvent, err)
			}
			if !slices.Equal(ev.Resources, canon) {
				return fmt.Errorf("%w: resources must be canonical", ErrInvalidEvent)
			}
		}
	}

	switch ev.Kind {
	case EventEnqueue:
		if ev.RequestMeta == nil {
			return fmt.Errorf("%w: enqueue requires request_meta", ErrInvalidEvent)
		}
		if ev.State != contract.StateQueued && ev.State != contract.StateWaitingApproval {
			return fmt.Errorf("%w: enqueue requires state queued or waiting_approval, got %q", ErrInvalidEvent, ev.State)
		}
		if ev.Outcome != "" {
			return fmt.Errorf("%w: enqueue must not set outcome %q", ErrInvalidEvent, ev.Outcome)
		}
		if len(ev.Resources) == 0 {
			return fmt.Errorf("%w: enqueue requires resources", ErrInvalidEvent)
		}
		if ev.Reason != "" {
			return fmt.Errorf("%w: enqueue must not set reason", ErrInvalidEvent)
		}
		if len(ev.UnresolvedPlans) > 0 {
			return fmt.Errorf("%w: enqueue must not set unresolved_plans", ErrInvalidEvent)
		}
		if len(ev.RequestMeta.Callers) > 0 {
			want := CallerRecord{CallerID: ev.RequestMeta.CallerID, IdempotencyKey: ev.RequestMeta.IdempotencyKey}
			if len(ev.RequestMeta.Callers) != 1 || ev.RequestMeta.Callers[0] != want {
				return fmt.Errorf("%w: enqueue request_meta.callers must match primary uncanceled caller", ErrInvalidEvent)
			}
		}
	case EventJoin:
		if ev.Caller == nil {
			return fmt.Errorf("%w: join requires caller", ErrInvalidEvent)
		}
		if ev.State != "" || ev.Outcome != "" || len(ev.Resources) != 0 || ev.Reason != "" || len(ev.UnresolvedPlans) != 0 {
			return fmt.Errorf("%w: join must only set caller", ErrInvalidEvent)
		}
	case EventApprove:
		if ev.State != "" || ev.Outcome != "" || len(ev.Resources) != 0 || ev.Reason != "" || len(ev.UnresolvedPlans) != 0 {
			return fmt.Errorf("%w: approve must not set state, outcome, resources, reason, or unresolved_plans", ErrInvalidEvent)
		}
	case EventCancelCaller:
		if ev.Caller == nil {
			return fmt.Errorf("%w: cancel_caller requires caller", ErrInvalidEvent)
		}
		if len(ev.Resources) != 0 || ev.Reason != "" || len(ev.UnresolvedPlans) != 0 {
			return fmt.Errorf("%w: cancel_caller must not set resources, reason, or unresolved_plans", ErrInvalidEvent)
		}
		partial := ev.State == "" && ev.Outcome == ""
		final := ev.State == contract.StateCanceled && ev.Outcome == contract.OutcomeCanceled
		if !partial && !final {
			return fmt.Errorf("%w: cancel_caller requires empty or canceled state/outcome, got (%q, %q)", ErrInvalidEvent, ev.State, ev.Outcome)
		}
	case EventReserve:
		if len(ev.Resources) == 0 {
			return fmt.Errorf("%w: reserve requires resources", ErrInvalidEvent)
		}
	case EventUncertain:
		if ev.State != contract.StateUncertain {
			return fmt.Errorf("%w: uncertain requires state %q, got %q", ErrInvalidEvent, contract.StateUncertain, ev.State)
		}
	case EventTerminal:
		if !ev.State.IsTerminal() {
			return fmt.Errorf("%w: terminal requires terminal state, got %q", ErrInvalidEvent, ev.State)
		}
		if !ev.Outcome.Valid() {
			return fmt.Errorf("%w: terminal requires valid outcome, got %q", ErrInvalidEvent, ev.Outcome)
		}
	case EventOverride:
		if strings.TrimSpace(ev.Reason) == "" {
			return fmt.Errorf("%w: override requires non-empty reason", ErrInvalidEvent)
		}
		if ev.State != contract.StateFailed {
			return fmt.Errorf("%w: override requires state %q, got %q", ErrInvalidEvent, contract.StateFailed, ev.State)
		}
		if !ev.Outcome.Valid() {
			return fmt.Errorf("%w: override requires valid outcome, got %q", ErrInvalidEvent, ev.Outcome)
		}
	case EventRecordHold:
		if ev.TargetKey == "" || ev.DeployRef == "" {
			return fmt.Errorf("%w: record_hold requires target_key and deploy_ref", ErrInvalidEvent)
		}
		if strings.TrimSpace(ev.Reason) == "" {
			return fmt.Errorf("%w: record_hold requires non-empty reason", ErrInvalidEvent)
		}
		if ev.State != "" || ev.Outcome != "" || ev.SupersededBy != "" || ev.LatchFailedDeploy || ev.RequestMeta != nil || ev.Caller != nil || len(ev.Resources) != 0 || len(ev.UnresolvedPlans) != 0 {
			return fmt.Errorf("%w: record_hold must only set target_key, deploy_ref, reason, and optional request_id", ErrInvalidEvent)
		}
	case EventClearHold:
		if ev.TargetKey == "" || ev.DeployRef == "" {
			return fmt.Errorf("%w: clear_hold requires target_key and deploy_ref", ErrInvalidEvent)
		}
		if ev.Reason != "" || ev.State != "" || ev.Outcome != "" || ev.SupersededBy != "" || ev.LatchFailedDeploy || ev.RequestMeta != nil || ev.Caller != nil || len(ev.Resources) != 0 || len(ev.UnresolvedPlans) != 0 {
			return fmt.Errorf("%w: clear_hold must only set target_key and deploy_ref", ErrInvalidEvent)
		}
	case EventSavePlan:
		if ev.TargetKey == "" || ev.DeployRef == "" {
			return fmt.Errorf("%w: save_plan requires target_key and deploy_ref", ErrInvalidEvent)
		}
		if ev.PlanJSON == "" || len(ev.PlanJSON) > maxPlanJSONBytes {
			return fmt.Errorf("%w: save_plan requires plan_json within %d bytes", ErrInvalidEvent, maxPlanJSONBytes)
		}
		if ev.Reason != "" || ev.State != "" || ev.Outcome != "" || ev.SupersededBy != "" || ev.LatchFailedDeploy || ev.RequestMeta != nil || ev.Caller != nil || len(ev.Resources) != 0 || len(ev.UnresolvedPlans) != 0 {
			return fmt.Errorf("%w: save_plan must only set target_key, deploy_ref, and plan_json", ErrInvalidEvent)
		}
	case EventSettleOrigin:
		if ev.TargetKey == "" || ev.DeployRef == "" || strings.TrimSpace(ev.Reason) == "" {
			return fmt.Errorf("%w: settle_origin requires target_key, deploy_ref, and reason (repo)", ErrInvalidEvent)
		}
		if ev.State != "" || ev.Outcome != "" || ev.SupersededBy != "" || ev.LatchFailedDeploy || ev.RequestMeta != nil || ev.Caller != nil || len(ev.Resources) != 0 || len(ev.UnresolvedPlans) != 0 {
			return fmt.Errorf("%w: settle_origin must only set target_key, deploy_ref, and reason", ErrInvalidEvent)
		}
	case EventClearSettleOrigin:
		if ev.TargetKey == "" || ev.DeployRef != "" {
			return fmt.Errorf("%w: clear_settle_origin requires target_key and no deploy_ref", ErrInvalidEvent)
		}
		if ev.Reason != "" || ev.State != "" || ev.Outcome != "" || ev.SupersededBy != "" || ev.LatchFailedDeploy || ev.RequestMeta != nil || ev.Caller != nil || len(ev.Resources) != 0 || len(ev.UnresolvedPlans) != 0 {
			return fmt.Errorf("%w: clear_settle_origin must only set target_key", ErrInvalidEvent)
		}
	case EventRecordDecision:
		if ev.TargetKey == "" {
			return fmt.Errorf("%w: record_decision requires target_key", ErrInvalidEvent)
		}
		if ev.PlanJSON == "" || len(ev.PlanJSON) > maxPlanJSONBytes {
			return fmt.Errorf("%w: record_decision requires plan_json within %d bytes", ErrInvalidEvent, maxPlanJSONBytes)
		}
		if ev.Reason != "" || ev.State != "" || ev.Outcome != "" || ev.SupersededBy != "" || ev.LatchFailedDeploy || ev.RequestMeta != nil || ev.Caller != nil || len(ev.Resources) != 0 || len(ev.UnresolvedPlans) != 0 {
			return fmt.Errorf("%w: record_decision must only set target_key, optional deploy_ref, and plan_json", ErrInvalidEvent)
		}
	}
	return nil
}

func validateCallerRecord(c CallerRecord) error {
	if c.CallerID == "" || !validOptionalText(c.CallerID) || c.IdempotencyKey == "" || !validOptionalText(c.IdempotencyKey) {
		return fmt.Errorf("%w: invalid caller entry (%q, %q)", ErrInvalidEvent, c.CallerID, c.IdempotencyKey)
	}
	return nil
}

func validateRequestMeta(m *RequestMetadata) error {
	for _, field := range []struct {
		name, val string
	}{
		{"caller_id", m.CallerID},
		{"idempotency_key", m.IdempotencyKey},
		{"operation", m.Operation},
		{"target_key", m.TargetKey},
	} {
		if field.val == "" || !validOptionalText(field.val) {
			return fmt.Errorf("%w: invalid request_meta.%s %q", ErrInvalidEvent, field.name, field.val)
		}
	}
	if !m.Class.Valid() {
		return fmt.Errorf("%w: invalid request_meta.class %q", ErrInvalidEvent, m.Class)
	}
	if !validOptionalText(m.JoinKey) {
		return fmt.Errorf("%w: invalid request_meta.join_key %q", ErrInvalidEvent, m.JoinKey)
	}
	if !validOptionalText(m.CallerDeployRef) {
		return fmt.Errorf("%w: invalid request_meta.caller_deploy_ref %q", ErrInvalidEvent, m.CallerDeployRef)
	}
	type callerKey struct{ caller, key string }
	seen := make(map[callerKey]struct{}, len(m.Callers))
	for _, c := range m.Callers {
		if err := validateCallerRecord(c); err != nil {
			return fmt.Errorf("%w: invalid request_meta.callers entry (%q, %q)", ErrInvalidEvent, c.CallerID, c.IdempotencyKey)
		}
		ck := callerKey{c.CallerID, c.IdempotencyKey}
		if _, dup := seen[ck]; dup {
			return fmt.Errorf("%w: duplicate request_meta.callers entry (%q, %q)", ErrInvalidEvent, c.CallerID, c.IdempotencyKey)
		}
		seen[ck] = struct{}{}
	}
	return nil
}

func encodeRecord(ev Event) ([]byte, error) {
	payload, err := jsonv2.Marshal(ev, jsonv2.Deterministic(true))
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(payload)
	frame := make([]byte, hexChecksumLen+1+len(payload)+1)
	hex.Encode(frame[:hexChecksumLen], sum[:])
	frame[hexChecksumLen] = ' '
	copy(frame[hexChecksumLen+1:], payload)
	frame[len(frame)-1] = '\n'
	if len(frame) > maxLineBytes {
		return nil, fmt.Errorf("%w: encoded frame size %d exceeds %d", ErrInvalidEvent, len(frame), maxLineBytes)
	}
	return frame, nil
}

// ParseRecord verifies framing, lowercase SHA-256 checksum, strict JSON v2
// decoding, and event semantics for a single newline-terminated WAL record.
func ParseRecord(line []byte) (Event, error) {
	if len(line) > maxLineBytes {
		return Event{}, fmt.Errorf("%w: record length %d exceeds limit %d", ErrCorruptRecord, len(line), maxLineBytes)
	}
	if len(line) == 0 || line[len(line)-1] != '\n' {
		return Event{}, fmt.Errorf("%w: %w: missing trailing newline", ErrCorruptRecord, ErrTruncatedRecord)
	}
	body := line[:len(line)-1]
	if len(body) < hexChecksumLen+2 || body[hexChecksumLen] != ' ' {
		return Event{}, fmt.Errorf("%w: invalid frame header", ErrCorruptRecord)
	}
	for _, b := range body[:hexChecksumLen] {
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return Event{}, fmt.Errorf("%w: checksum must be 64 lowercase hex digits", ErrCorruptRecord)
		}
	}
	var wantSum [sha256.Size]byte
	if _, err := hex.Decode(wantSum[:], body[:hexChecksumLen]); err != nil {
		return Event{}, fmt.Errorf("%w: decode checksum: %w", ErrCorruptRecord, err)
	}
	payload := body[hexChecksumLen+1:]
	gotSum := sha256.Sum256(payload)
	if gotSum != wantSum {
		return Event{}, fmt.Errorf("%w: %w", ErrCorruptRecord, ErrChecksumMismatch)
	}

	var ev Event
	if err := jsonv2.Unmarshal(payload, &ev, jsonv2.RejectUnknownMembers(true)); err != nil {
		return Event{}, fmt.Errorf("%w: decode json: %w", ErrCorruptRecord, err)
	}
	if err := validateEvent(ev, true); err != nil {
		return Event{}, fmt.Errorf("%w: %w", ErrCorruptRecord, err)
	}
	return ev, nil
}

// Log is a mutex-guarded, fsynced append-only WAL file.
type Log struct {
	mu      sync.Mutex
	file    *os.File
	events  []Event
	lastSeq uint64
	closed  bool
	corrupt bool
}

// Open opens or creates the WAL at path with mode 0600 and replays all records,
// failing closed on any framing, checksum, JSON, semantic, or sequence error.
func Open(path string) (*Log, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, walFileMode)
	if err != nil {
		return nil, err
	}
	if err := syncDir(filepath.Dir(path)); err != nil {
		return nil, errors.Join(err, f.Close())
	}

	r := bufio.NewReader(f)
	events := make([]Event, 0)
	var offset int64
	lineNum := 0
	expectedSeq := uint64(1)
	for {
		line, atEOF, err := readBoundedLine(r, maxLineBytes)
		if errors.Is(err, io.EOF) {
			break
		}
		lineNum++
		if err != nil {
			return nil, corruptOpenErr(f, lineNum, offset, atEOF, err)
		}
		ev, err := ParseRecord(line)
		if err != nil {
			return nil, corruptOpenErr(f, lineNum, offset, atEOF, err)
		}
		if ev.Seq != expectedSeq {
			seqErr := fmt.Errorf("%w: got %d, want %d", ErrSequenceMismatch, ev.Seq, expectedSeq)
			return nil, corruptOpenErr(f, lineNum, offset, false, seqErr)
		}
		events = append(events, ev)
		offset += int64(len(line))
		expectedSeq++
	}

	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return &Log{
		file:    f,
		events:  events,
		lastSeq: expectedSeq - 1,
	}, nil
}

func corruptOpenErr(f *os.File, line int, offset int64, atEOF bool, err error) error {
	return errors.Join(&CorruptError{
		Line:   line,
		Offset: offset,
		AtEOF:  atEOF,
		Err:    wrapCorrupt(err),
	}, f.Close())
}

func wrapCorrupt(err error) error {
	if errors.Is(err, ErrCorruptRecord) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrCorruptRecord, err)
}

func syncDir(dirPath string) error {
	dir, err := os.Open(dirPath)
	if err != nil {
		return err
	}
	syncErr := dir.Sync()
	closeErr := dir.Close()
	return errors.Join(syncErr, closeErr)
}

func readBoundedLine(r *bufio.Reader, limit int) ([]byte, bool, error) {
	var buf []byte
	for {
		frag, err := r.ReadSlice('\n')
		if len(buf)+len(frag) > limit {
			return nil, false, fmt.Errorf("%w: line exceeds %d bytes", ErrCorruptRecord, limit)
		}
		buf = append(buf, frag...)
		if err == nil {
			return buf, false, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			if len(buf) == 0 {
				return nil, true, io.EOF
			}
			return buf, true, nil
		}
		return nil, false, err
	}
}

// Append validates, assigns the next monotonic sequence number, fsyncs, and
// records ev in the log. A canceled context leaves the WAL untouched.
func (l *Log) Append(ctx context.Context, ev Event) (Event, error) {
	if err := ctx.Err(); err != nil {
		return Event{}, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Event{}, err
	}
	if l.closed {
		return Event{}, ErrClosed
	}
	if l.corrupt {
		return Event{}, fmt.Errorf("%w: log marked corrupt after failed rollback", ErrCorruptRecord)
	}

	ev = cloneEvent(ev)
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	} else {
		ev.Time = ev.Time.UTC()
	}
	if ev.RequestMeta != nil && !ev.RequestMeta.NotBefore.IsZero() {
		ev.RequestMeta.NotBefore = ev.RequestMeta.NotBefore.UTC()
	}
	if len(ev.Resources) > 0 {
		canon, err := contract.CanonicalResources(ev.Resources...)
		if err != nil {
			return Event{}, fmt.Errorf("%w: %w", ErrInvalidEvent, err)
		}
		ev.Resources = canon
	}
	ev.Seq = l.lastSeq + 1
	if err := validateEvent(ev, true); err != nil {
		return Event{}, err
	}

	frame, err := encodeRecord(ev)
	if err != nil {
		return Event{}, err
	}
	prevOffset, err := l.file.Seek(0, io.SeekEnd)
	if err != nil {
		return Event{}, err
	}
	if err := writeAndSync(l.file, frame); err != nil {
		truncErr := l.file.Truncate(prevOffset)
		syncErr := l.file.Sync()
		_, seekErr := l.file.Seek(prevOffset, io.SeekStart)
		if truncErr != nil || syncErr != nil || seekErr != nil {
			l.corrupt = true
		}
		return Event{}, errors.Join(err, truncErr, syncErr, seekErr)
	}

	l.events = append(l.events, cloneEvent(ev))
	l.lastSeq = ev.Seq
	return cloneEvent(ev), nil
}

func writeAndSync(f *os.File, frame []byte) error {
	for len(frame) > 0 {
		n, err := f.Write(frame)
		frame = frame[n:]
		if err != nil {
			return err
		}
	}
	return f.Sync()
}

// Events returns a deep-cloned, non-nil slice of all committed events.
func (l *Log) Events() []Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Event, len(l.events))
	for i, ev := range l.events {
		out[i] = cloneEvent(ev)
	}
	return out
}

// LastSeq returns the highest committed sequence number, or 0 if empty.
func (l *Log) LastSeq() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastSeq
}

// Close syncs and closes the underlying WAL file. Subsequent Close calls return
// nil, while Append returns ErrClosed.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	syncErr := l.file.Sync()
	closeErr := l.file.Close()
	return errors.Join(syncErr, closeErr)
}
