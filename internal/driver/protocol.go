// Package driver implements the deploy-guard-driver.v1 protocol and validator.
package driver

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

const (
	// ProtocolVersion is the driver wire protocol.
	ProtocolVersion = "deploy-guard-driver.v1"
	// MaxMessageBytes caps message size (4 MiB).
	MaxMessageBytes = 4 << 20
	maxStageIDBytes = 128
)

var (
	ErrInvalidProtocol       = errors.New("invalid protocol")
	ErrInvalidVerb           = errors.New("invalid verb")
	ErrInvalidRequest        = errors.New("invalid request")
	ErrInvalidResponse       = errors.New("invalid response")
	ErrInvalidStage          = errors.New("invalid stage")
	ErrStageCycle            = errors.New("stage cycle")
	ErrMessageTooLarge       = errors.New("message too large")
	ErrResponseContradiction = errors.New("response contradiction")
)

// Verb identifies a driver subprocess command.
type Verb string

const (
	VerbPlan    Verb = "plan"
	VerbRun     Verb = "run"
	VerbObserve Verb = "observe"
	VerbStop    Verb = "stop"
)

// Valid reports whether v is a recognized driver verb.
func (v Verb) Valid() bool {
	return v == VerbPlan || v == VerbRun || v == VerbObserve || v == VerbStop
}

// IsReadOnly reports whether v inspects state without mutating targets.
func (v Verb) IsReadOnly() bool { return v == VerbPlan || v == VerbObserve }

// StageSpec declares one stage of a planned operation.
type StageSpec struct {
	ID        string   `json:"id"`
	Name      string   `json:"name,omitzero"`
	Kind      string   `json:"kind,omitzero"`
	DependsOn []string `json:"depends_on,omitzero"`
	Resources []string `json:"resources,omitzero"`
	Optional  bool     `json:"optional,omitzero"`
	ReadOnly  bool     `json:"read_only,omitzero"`
}

// Request is the JSON payload sent to a driver on stdin.
type Request struct {
	Protocol  string                    `json:"protocol"`
	Verb      Verb                      `json:"verb"`
	RequestID string                    `json:"request_id"`
	Operation string                    `json:"operation"`
	Target    string                    `json:"target,omitzero"`
	Resources []string                  `json:"resources,omitzero"`
	Pins      map[string]string         `json:"pins,omitzero"`
	Params    map[string]jsontext.Value `json:"params,omitzero"`
	ScopeID   string                    `json:"scope_id,omitzero"`
	Reason    string                    `json:"reason,omitzero"`
}

// StepResult records one stage or component outcome.
type StepResult struct {
	StageID   string           `json:"stage_id"`
	Host      string           `json:"host,omitzero"`
	Component string           `json:"component,omitzero"`
	Verdict   contract.Verdict `json:"verdict"`
	Code      string           `json:"code,omitzero"`
	Summary   string           `json:"summary,omitzero"`
}

// ObserveStatus reports live process and child state during VerbObserve.
type ObserveStatus struct {
	Alive          bool                  `json:"alive"`
	ChildrenExited bool                  `json:"children_exited"`
	State          contract.RequestState `json:"state,omitzero"`
	Detail         string                `json:"detail,omitzero"`
}

// Response is the JSON payload read from a driver on stdout.
type Response struct {
	Protocol        string                  `json:"protocol"`
	Verb            Verb                    `json:"verb"`
	RequestID       string                  `json:"request_id"`
	Outcome         contract.Outcome        `json:"outcome"`
	State           contract.RequestState   `json:"state,omitzero"`
	Contention      contract.ContentionCode `json:"contention,omitzero"`
	ContentionOwner string                  `json:"contention_owner,omitzero"`
	Code            string                  `json:"code,omitzero"`
	Summary         string                  `json:"summary,omitzero"`
	NextAction      string                  `json:"next_action,omitzero"`
	LogRef          string                  `json:"log_ref,omitzero"`
	Stages          []StageSpec             `json:"stages,omitzero"`
	Resources       []string                `json:"resources,omitzero"`
	Steps           []StepResult            `json:"steps,omitzero"`
	UnresolvedPlans []string                `json:"unresolved_plans,omitzero"`
	Pins            map[string]string       `json:"pins,omitzero"`
	Observed        *ObserveStatus          `json:"observed,omitzero"`
}

func validID(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}

func validText(s string, req bool) bool {
	if s == "" {
		return !req
	}
	return strings.TrimSpace(s) == s && !strings.ContainsFunc(s, unicode.IsControl)
}

func checkTexts(w error, vals ...string) error {
	for _, v := range vals {
		if !validText(v, false) {
			return fmt.Errorf("%w: bad text", w)
		}
	}
	return nil
}

func checkPins(pins map[string]string, w error) error {
	for _, k := range slices.Sorted(maps.Keys(pins)) {
		if !validID(k) || !validText(pins[k], true) {
			return fmt.Errorf("%w: bad pin %q", w, k)
		}
	}
	return nil
}

func checkRes(res []string, canon bool, w error) error {
	if len(res) == 0 {
		return nil
	}
	c, err := contract.CanonicalResources(res...)
	if err != nil {
		return fmt.Errorf("%w: %w", w, err)
	}
	if canon && !slices.Equal(res, c) {
		return fmt.Errorf("%w: non-canonical resources", w)
	}
	return nil
}

func wrapf(w error, msg string, args ...any) error {
	return fmt.Errorf("%w: "+msg, append([]any{w}, args...)...)
}

func contra(msg string, args ...any) error {
	return fmt.Errorf("%w: %w: "+msg, append([]any{ErrInvalidResponse, ErrResponseContradiction}, args...)...)
}

// OrderStages returns defensively copied stages in deterministic topo order.
func OrderStages(stages []StageSpec) ([]StageSpec, error) {
	if len(stages) == 0 {
		return []StageSpec{}, nil
	}
	idx, canonRes := make(map[string]int, len(stages)), make([][]string, len(stages))
	for i, s := range stages {
		if !validID(s.ID) || len(s.ID) > maxStageIDBytes {
			return nil, wrapf(ErrInvalidStage, "id %q", s.ID)
		}
		if _, dup := idx[s.ID]; dup {
			return nil, wrapf(ErrInvalidStage, "dup %q", s.ID)
		}
		if !validText(s.Name, false) || !validText(s.Kind, false) {
			return nil, wrapf(ErrInvalidStage, "%q text", s.ID)
		}
		if len(s.Resources) > 0 {
			c, err := contract.CanonicalResources(s.Resources...)
			if err != nil {
				return nil, wrapf(ErrInvalidStage, "%q: %w", s.ID, err)
			}
			canonRes[i] = c
		}
		idx[s.ID] = i
	}
	inDeg, deps := make([]int, len(stages)), make([][]int, len(stages))
	for i, s := range stages {
		seen := make(map[string]struct{}, len(s.DependsOn))
		for _, d := range s.DependsOn {
			j, ok := idx[d]
			if d == "" || d == s.ID || !ok {
				return nil, wrapf(ErrInvalidStage, "%q dep %q", s.ID, d)
			}
			if _, dup := seen[d]; dup {
				return nil, wrapf(ErrInvalidStage, "%q dup dep %q", s.ID, d)
			}
			seen[d] = struct{}{}
			inDeg[i]++
			deps[j] = append(deps[j], i)
		}
	}
	done, out := make([]bool, len(stages)), make([]StageSpec, 0, len(stages))
	for range len(stages) {
		next := -1
		for i := range len(stages) {
			if !done[i] && inDeg[i] == 0 {
				next = i
				break
			}
		}
		if next < 0 {
			return nil, ErrStageCycle
		}
		done[next] = true
		s := stages[next]
		s.DependsOn, s.Resources = slices.Clone(s.DependsOn), canonRes[next]
		out = append(out, s)
		for _, j := range deps[next] {
			inDeg[j]--
		}
	}
	return out, nil
}

// PlanResources orders stages and returns the canonical resource union.
func PlanResources(stages []StageSpec, extraResources ...string) ([]string, error) {
	ordered, err := OrderStages(stages)
	if err != nil {
		return nil, err
	}
	merged := slices.Clone(extraResources)
	for _, s := range ordered {
		merged = append(merged, s.Resources...)
	}
	return contract.CanonicalResources(merged...)
}

// Validate checks request invariants.
func (r Request) Validate() error {
	if r.Protocol != ProtocolVersion {
		return wrapf(ErrInvalidProtocol, "%q", r.Protocol)
	}
	if !r.Verb.Valid() {
		return wrapf(ErrInvalidVerb, "%q", r.Verb)
	}
	if !validID(r.RequestID) || !validText(r.Operation, true) {
		return wrapf(ErrInvalidRequest, "id/op")
	}
	if err := checkTexts(ErrInvalidRequest, r.Target, r.ScopeID, r.Reason); err != nil {
		return err
	}
	if err := checkRes(r.Resources, false, ErrInvalidRequest); err != nil {
		return err
	}
	if err := checkPins(r.Pins, ErrInvalidRequest); err != nil {
		return err
	}
	for _, k := range slices.Sorted(maps.Keys(r.Params)) {
		if !validText(k, true) || !r.Params[k].IsValid() {
			return wrapf(ErrInvalidRequest, "param %q", k)
		}
	}
	return nil
}

func (r Response) effectiveState() contract.RequestState {
	if r.State != "" {
		return r.State
	}
	if r.Observed != nil {
		return r.Observed.State
	}
	return ""
}

// ValidateFor fail-closed validates r against req.
func (r Response) ValidateFor(req Request) error {
	if err := req.Validate(); err != nil {
		return err
	}
	if r.Protocol != ProtocolVersion {
		return wrapf(ErrInvalidProtocol, "%q", r.Protocol)
	}
	if !r.Verb.Valid() || r.Verb != req.Verb || r.RequestID != req.RequestID || !r.Outcome.Valid() {
		return wrapf(ErrInvalidResponse, "envelope")
	}
	if r.State != "" && !r.State.Valid() {
		return wrapf(ErrInvalidResponse, "state %q", r.State)
	}
	if r.Verb != VerbObserve && r.Observed != nil {
		return contra("observed on %s", r.Verb)
	}
	if o := r.Observed; o != nil {
		if (o.State != "" && !o.State.Valid()) || !validText(o.Detail, false) {
			return wrapf(ErrInvalidResponse, "bad observed")
		}
		if o.Alive && o.ChildrenExited {
			return contra("alive+exited")
		}
		if r.State != "" && o.State != "" && r.State != o.State {
			return contra("state %q!=%q", r.State, o.State)
		}
	}
	eff := r.effectiveState()
	if r.Contention != "" {
		if !r.Contention.Valid() {
			return wrapf(ErrInvalidResponse, "contention %q", r.Contention)
		}
		if eff == contract.StateSucceeded {
			return contra("contention+succeeded")
		}
	}
	if r.ContentionOwner != "" && (r.Contention == "" || !validText(r.ContentionOwner, false)) {
		return wrapf(ErrInvalidResponse, "contention_owner")
	}
	if err := checkTexts(ErrInvalidResponse, r.Code, r.Summary, r.NextAction, r.LogRef); err != nil {
		return err
	}
	if err := checkPins(r.Pins, ErrInvalidResponse); err != nil {
		return err
	}
	for _, s := range r.Steps {
		if !validID(s.StageID) || len(s.StageID) > maxStageIDBytes || !s.Verdict.Valid() {
			return wrapf(ErrInvalidResponse, "step")
		}
		if err := checkTexts(ErrInvalidResponse, s.Host, s.Component, s.Code, s.Summary); err != nil {
			return err
		}
	}
	for _, p := range r.UnresolvedPlans {
		if !validText(p, true) {
			return wrapf(ErrInvalidResponse, "unresolved_plans")
		}
	}
	if err := checkRes(r.Resources, true, ErrInvalidResponse); err != nil {
		return err
	}
	switch r.Outcome {
	case contract.OutcomeInvalidRequest, contract.OutcomeRefused:
		if eff != "" && eff != contract.StateRefused {
			return contra("outcome/state")
		}
	case contract.OutcomeCanceled:
		if eff != "" && eff != contract.StateCanceled {
			return contra("outcome/state")
		}
	case contract.OutcomeUncertain:
		if eff != "" && eff != contract.StateUncertain {
			return contra("outcome/state")
		}
	}
	if eff.IsTerminal() && r.Observed != nil && (r.Observed.Alive || !r.Observed.ChildrenExited) {
		return contra("terminal %q", eff)
	}
	if eff == contract.StatePartial && len(r.UnresolvedPlans) == 0 {
		return wrapf(ErrInvalidResponse, "partial needs unresolved_plans")
	}
	return r.validateForVerb()
}

func (r Response) validateForVerb() error {
	switch r.Verb {
	case VerbPlan:
		if r.Outcome == contract.OutcomeOK {
			if r.State != "" {
				return contra("plan state %q", r.State)
			}
			// Explicit stages: [] means no work; absent or null stages is invalid
			// so a buggy driver cannot silently skip deployments forever (WHY-021).
			if r.Stages == nil {
				return wrapf(ErrInvalidResponse, "plan ok requires explicit stages array")
			}
		}
		if len(r.Stages) > 0 {
			ordered, err := OrderStages(r.Stages)
			if err != nil {
				return wrapf(ErrInvalidResponse, "%w", err)
			}
			for i := range r.Stages {
				if ordered[i].ID != r.Stages[i].ID {
					return wrapf(ErrInvalidResponse, "stage order")
				}
				if !slices.Equal(ordered[i].Resources, r.Stages[i].Resources) {
					return wrapf(ErrInvalidResponse, "stage %q resources not canonical", r.Stages[i].ID)
				}
			}
		}
	case VerbRun:
		if r.Outcome == contract.OutcomeOK && r.State != contract.StateSucceeded && r.State != contract.StatePartial && r.State != contract.StateFailed {
			return contra("run state %q", r.State)
		}
	case VerbObserve:
		if r.Outcome == contract.OutcomeOK && r.Observed == nil {
			return wrapf(ErrInvalidResponse, "missing observed")
		}
	case VerbStop:
		if r.Outcome == contract.OutcomeOK && r.State != "" && r.State != contract.StateCanceled && r.State != contract.StateFailed {
			return contra("stop state %q", r.State)
		}
	}
	return nil
}

func marshalBounded[T any](v T, wrap error) ([]byte, error) {
	out, err := jsonv2.Marshal(
		v,
		jsonv2.Deterministic(true),
		jsontext.CanonicalizeRawInts(false),
		jsontext.CanonicalizeRawFloats(false),
		jsontext.ReorderRawObjects(true),
	)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", wrap, err)
	}
	if len(out) > MaxMessageBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrMessageTooLarge, len(out), MaxMessageBytes)
	}
	return out, nil
}

func decodeBounded[T any](data []byte, wrap error) (T, error) {
	var zero T
	if len(data) > MaxMessageBytes {
		return zero, fmt.Errorf("%w: %d > %d", ErrMessageTooLarge, len(data), MaxMessageBytes)
	}
	if err := jsonv2.Unmarshal(data, &zero, jsonv2.RejectUnknownMembers(true)); err != nil {
		return zero, fmt.Errorf("%w: %w", wrap, err)
	}
	return zero, nil
}

// MarshalRequest validates and deterministically encodes req.
func MarshalRequest(req Request) ([]byte, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	return marshalBounded(req, ErrInvalidRequest)
}

// DecodeRequest strictly decodes and validates a request.
func DecodeRequest(data []byte) (Request, error) {
	req, err := decodeBounded[Request](data, ErrInvalidRequest)
	if err != nil {
		return Request{}, err
	}
	if err := req.Validate(); err != nil {
		return Request{}, err
	}
	return req, nil
}

// MarshalResponse deterministically encodes resp.
func MarshalResponse(resp Response) ([]byte, error) {
	return marshalBounded(resp, ErrInvalidResponse)
}

// DecodeResponse strictly decodes a response.
func DecodeResponse(data []byte) (Response, error) {
	return decodeBounded[Response](data, ErrInvalidResponse)
}
