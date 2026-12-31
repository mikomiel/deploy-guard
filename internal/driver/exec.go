package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

// Driver executes the four deploy-guard-driver.v1 verbs.
type Driver interface {
	Plan(ctx context.Context, req Request) (Response, error)
	Run(ctx context.Context, req Request) (Response, error)
	Observe(ctx context.Context, req Request) (Response, error)
	Stop(ctx context.Context, req Request) (Response, error)
}

// ExecError reports a failed, canceled, oversized, or invalid driver run.
type ExecError struct {
	Verb     Verb
	ExitCode int
	Stderr   string
	Err      error
}

func (e *ExecError) Error() string {
	if e.Stderr != "" {
		return fmt.Sprintf("driver %s (exit %d): %v (stderr: %s)", e.Verb, e.ExitCode, e.Err, e.Stderr)
	}
	return fmt.Sprintf("driver %s (exit %d): %v", e.Verb, e.ExitCode, e.Err)
}

func (e *ExecError) Unwrap() error { return e.Err }

// ExecDriver invokes a driver executable directly without a shell.
type ExecDriver struct {
	Command        string
	Args           []string
	Env            []string
	Dir            string
	MaxOutputBytes int
	MaxStderrBytes int
	WaitDelay      time.Duration
}

var _ Driver = (*ExecDriver)(nil)

func (d *ExecDriver) Plan(ctx context.Context, r Request) (Response, error) {
	return d.invoke(ctx, VerbPlan, r)
}
func (d *ExecDriver) Run(ctx context.Context, r Request) (Response, error) {
	return d.invoke(ctx, VerbRun, r)
}
func (d *ExecDriver) Observe(ctx context.Context, r Request) (Response, error) {
	return d.invoke(ctx, VerbObserve, r)
}
func (d *ExecDriver) Stop(ctx context.Context, r Request) (Response, error) {
	return d.invoke(ctx, VerbStop, r)
}

type limitedBuffer struct {
	buf      bytes.Buffer
	limit    int
	overflow bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	n, rem := len(p), b.limit-b.buf.Len()
	if n > rem {
		b.overflow = true
		p = p[:max(rem, 0)]
	}
	_, _ = b.buf.Write(p)
	return n, nil
}

func (d *ExecDriver) invoke(ctx context.Context, verb Verb, req Request) (Response, error) {
	if d == nil || d.Command == "" {
		return Response{}, fmt.Errorf("%w: empty driver command", ErrInvalidRequest)
	}
	req.Protocol, req.Verb = ProtocolVersion, verb
	payload, err := MarshalRequest(req)
	if err != nil {
		return Response{}, err
	}
	if err := ctx.Err(); err != nil {
		return Response{}, &ExecError{Verb: verb, ExitCode: -1, Err: err}
	}
	maxOut, maxErr, wait := d.MaxOutputBytes, d.MaxStderrBytes, d.WaitDelay
	if maxOut <= 0 {
		maxOut = MaxMessageBytes
	}
	if maxErr <= 0 {
		maxErr = 64 << 10
	}
	if wait <= 0 {
		wait = 5 * time.Second
	}

	cmd := exec.CommandContext(ctx, d.Command, append(slices.Clone(d.Args), string(verb))...)
	cmd.Dir, cmd.Env, cmd.WaitDelay = d.Dir, slices.Clone(d.Env), wait
	cmd.Stdin = bytes.NewReader(payload)
	stdout, stderr := limitedBuffer{limit: maxOut + 1}, limitedBuffer{limit: maxErr}
	cmd.Stdout, cmd.Stderr = &stdout, &stderr

	runErr := cmd.Run()
	exitCode := 0
	if exitErr, ok := errors.AsType[*exec.ExitError](runErr); ok {
		exitCode = exitErr.ExitCode()
	} else if runErr != nil {
		exitCode = -1
	}
	stderrText := strings.TrimSpace(stderr.buf.String())
	fail := func(err error) (Response, error) {
		return Response{}, &ExecError{Verb: verb, ExitCode: exitCode, Stderr: stderrText, Err: err}
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if stdout.overflow || stdout.buf.Len() > maxOut {
		return fail(fmt.Errorf("%w: stdout > %d", ErrMessageTooLarge, maxOut))
	}

	raw := stdout.buf.Bytes()
	if exitCode == 0 {
		resp, err := DecodeResponse(raw)
		if err != nil {
			return fail(err)
		}
		if err := resp.ValidateFor(req); err != nil {
			return fail(err)
		}
		return resp, nil
	}
	if len(raw) > 0 {
		if resp, err := DecodeResponse(raw); err == nil && resp.ValidateFor(req) == nil {
			if resp.Outcome == contract.OutcomeOK && (resp.State == "" || resp.State == contract.StateSucceeded) {
				return fail(fmt.Errorf("%w: exit %d with ok/%q", ErrResponseContradiction, exitCode, resp.State))
			}
			return resp, nil
		}
	}
	return fail(runErr)
}
