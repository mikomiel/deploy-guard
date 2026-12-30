// Package contract defines the shared request lifecycle, outcome, verdict,
// contention, and resource canonicalization types.
package contract

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
)

const (
	// ControllerVenvPrefix prefixes reservation keys for a controller Python
	// environment on a specific host.
	ControllerVenvPrefix = "controller-venv:"

	maxHostLen     = 200
	maxResourceLen = 256
)

var (
	ErrInvalidState      = errors.New("invalid request state")
	ErrInvalidTransition = errors.New("invalid request transition")
	ErrInvalidClass      = errors.New("invalid request class")
	ErrInvalidResource   = errors.New("invalid resource identifier")
	ErrEmptyResources    = errors.New("resource list must not be empty")
)

// Outcome classifies the terminal or uncertain result of a request.
type Outcome string

const (
	OutcomeOK             Outcome = "ok"
	OutcomeInvalidRequest Outcome = "invalid_request"
	OutcomeRefused        Outcome = "refused"
	OutcomeCanceled       Outcome = "canceled"
	OutcomeUncertain      Outcome = "uncertain"
)

// Valid reports whether o is a recognized outcome.
func (o Outcome) Valid() bool {
	switch o {
	case OutcomeOK, OutcomeInvalidRequest, OutcomeRefused, OutcomeCanceled, OutcomeUncertain:
		return true
	default:
		return false
	}
}

// Verdict records the result of an individual check.
type Verdict string

const (
	VerdictPass        Verdict = "PASS"
	VerdictFail        Verdict = "FAIL"
	VerdictNotRun      Verdict = "NOT_RUN"
	VerdictUnavailable Verdict = "UNAVAILABLE"
)

// Valid reports whether v is a recognized verdict.
func (v Verdict) Valid() bool {
	switch v {
	case VerdictPass, VerdictFail, VerdictNotRun, VerdictUnavailable:
		return true
	default:
		return false
	}
}

// ContentionCode explains why a request could not immediately acquire locks.
type ContentionCode string

const (
	ContentionBusyRetryable     ContentionCode = "BUSY_RETRYABLE"
	ContentionForeignMarkerHeld ContentionCode = "FOREIGN_MARKER_HELD"
)

// Valid reports whether c is a recognized contention code.
func (c ContentionCode) Valid() bool {
	switch c {
	case ContentionBusyRetryable, ContentionForeignMarkerHeld:
		return true
	default:
		return false
	}
}

// RequestClass defines scheduling priority for a request.
type RequestClass string

const (
	ClassOperator RequestClass = "operator"
	ClassDeploy   RequestClass = "deploy"
	ClassConverge RequestClass = "converge"
	ClassCheck    RequestClass = "check"
)

// Valid reports whether c is a recognized request class.
func (c RequestClass) Valid() bool {
	_, err := c.Priority()
	return err == nil
}

// Priority returns the numeric scheduling rank (0 highest, 3 lowest).
func (c RequestClass) Priority() (int, error) {
	switch c {
	case ClassOperator:
		return 0, nil
	case ClassDeploy:
		return 1, nil
	case ClassConverge:
		return 2, nil
	case ClassCheck:
		return 3, nil
	default:
		return 0, fmt.Errorf("%w: %q", ErrInvalidClass, c)
	}
}

// RequestState represents the lifecycle state of a request.
type RequestState string

const (
	StateWaitingApproval RequestState = "waiting_approval"
	StateQueued          RequestState = "queued"
	StateRunning         RequestState = "running"
	StateSucceeded       RequestState = "succeeded"
	StatePartial         RequestState = "partial"
	StateFailed          RequestState = "failed"
	StateUncertain       RequestState = "uncertain"
	StateCanceled        RequestState = "canceled"
	StateSuperseded      RequestState = "superseded"
	StateRefused         RequestState = "refused"
	StateExpired         RequestState = "expired"
)

// Valid reports whether s is a recognized lifecycle state.
func (s RequestState) Valid() bool {
	switch s {
	case StateWaitingApproval, StateQueued, StateRunning, StateUncertain:
		return true
	default:
		return s.IsTerminal()
	}
}

// IsTerminal reports whether s has no outgoing transitions. Uncertain is not
// terminal because it still holds reservations until reconciled.
func (s RequestState) IsTerminal() bool {
	switch s {
	case StateSucceeded, StatePartial, StateFailed,
		StateCanceled, StateSuperseded, StateRefused, StateExpired:
		return true
	default:
		return false
	}
}

// HoldsReservations reports whether a request in state s still holds resource
// reservations.
func (s RequestState) HoldsReservations() bool {
	return s == StateRunning || s == StateUncertain
}

// TransitionOptions gates conditional lifecycle edges.
type TransitionOptions struct {
	NoChangeStarted bool
	ViaReconcile    bool
}

// ValidateTransition verifies whether transitioning from from to to is allowed
// under opts.
func ValidateTransition(from, to RequestState, opts TransitionOptions) error {
	if !from.Valid() {
		return fmt.Errorf("%w: from %q", ErrInvalidState, from)
	}
	if !to.Valid() {
		return fmt.Errorf("%w: to %q", ErrInvalidState, to)
	}

	var ok bool
	switch from {
	case StateWaitingApproval:
		ok = to == StateQueued || to == StateCanceled || to == StateRefused || to == StateExpired
	case StateQueued:
		ok = to == StateRunning || to == StateCanceled || to == StateSuperseded || to == StateRefused
	case StateRunning:
		ok = to == StateSucceeded || to == StatePartial || to == StateFailed || to == StateUncertain ||
			(to == StateQueued && opts.NoChangeStarted)
	case StateUncertain:
		ok = opts.ViaReconcile && (to == StateSucceeded || to == StatePartial || to == StateFailed)
	}
	if !ok {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	return nil
}

// ControllerVenvResource returns the canonical reservation key for host's
// controller virtual environment.
func ControllerVenvResource(host string) (string, error) {
	if host == "" || len(host) > maxHostLen {
		return "", fmt.Errorf("%w: host length must be 1..%d", ErrInvalidResource, maxHostLen)
	}
	for i := range len(host) {
		b := host[i]
		if b <= 0x20 || b >= 0x7f || b == ':' {
			return "", fmt.Errorf("%w: invalid byte in host %q", ErrInvalidResource, host)
		}
	}
	return ControllerVenvPrefix + host, nil
}

// CanonicalResources validates, deduplicates, and sorts resources into a fresh
// slice.
func CanonicalResources(resources ...string) ([]string, error) {
	if len(resources) == 0 {
		return nil, ErrEmptyResources
	}
	out := make([]string, len(resources))
	for i, r := range resources {
		if r == "" || len(r) > maxResourceLen {
			return nil, fmt.Errorf("%w: resource length must be 1..%d", ErrInvalidResource, maxResourceLen)
		}
		if strings.TrimSpace(r) != r {
			return nil, fmt.Errorf("%w: leading or trailing whitespace in %q", ErrInvalidResource, r)
		}
		for _, ch := range r {
			if unicode.IsControl(ch) {
				return nil, fmt.Errorf("%w: control character in %q", ErrInvalidResource, r)
			}
		}
		out[i] = r
	}
	slices.Sort(out)
	return slices.Clip(slices.Compact(out)), nil
}
