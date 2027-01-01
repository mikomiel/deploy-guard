package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

// DefaultAllowedEnvVars lists the minimal non-secret environment variables
// passed through when ExecDriver.Env is nil.
var DefaultAllowedEnvVars = []string{"PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "TZ", "USER", "LOGNAME"}

// ProxyEnvVars lists opt-in proxy and CA trust environment variables for
// drivers that explicitly need outbound egress configuration.
var ProxyEnvVars = []string{"HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY", "https_proxy", "http_proxy", "no_proxy", "SSL_CERT_FILE", "SSL_CERT_DIR"}

// BuildEnv constructs an explicit allowlisted environment slice from base,
// keeping only DefaultAllowedEnvVars and extraAllowed keys, then applying
// sorted overrides. Unlisted parent secrets are never inherited.
func BuildEnv(base []string, extraAllowed []string, overrides map[string]string) []string {
	allowed := make(map[string]struct{}, len(DefaultAllowedEnvVars)+len(extraAllowed))
	for _, k := range DefaultAllowedEnvVars {
		allowed[k] = struct{}{}
	}
	for _, k := range extraAllowed {
		if k != "" {
			allowed[k] = struct{}{}
		}
	}
	merged := make(map[string]string, len(allowed)+len(overrides))
	for _, entry := range base {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if _, keep := allowed[k]; keep {
			merged[k] = v
		}
	}
	for k, v := range overrides {
		if k != "" {
			merged[k] = v
		}
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}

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
	if d == nil || !filepath.IsAbs(d.Command) {
		return Response{}, fmt.Errorf("%w: driver command must be an absolute path", ErrInvalidRequest)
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
	if d.Env == nil {
		cmd.Env = BuildEnv(os.Environ(), nil, nil)
	} else {
		cmd.Env = slices.Clone(d.Env)
	}
	cmd.Dir, cmd.WaitDelay = d.Dir, wait
	cmd.Stdin = bytes.NewReader(payload)
	stdout, stderr := limitedBuffer{limit: maxOut + 1}, limitedBuffer{limit: maxErr}
	cmd.Stdout, cmd.Stderr = &stdout, &stderr

	runErr := cmd.Run()
	exitCode, exitedNormally := 0, false
	if runErr != nil {
		exitCode = -1
		if exitErr, ok := errors.AsType[*exec.ExitError](runErr); ok && exitErr.Exited() && exitErr.ExitCode() > 0 {
			exitCode = exitErr.ExitCode()
			exitedNormally = true
		}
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
	if runErr == nil {
		resp, err := DecodeResponse(raw)
		if err != nil {
			return fail(err)
		}
		if err := resp.ValidateFor(req); err != nil {
			return fail(err)
		}
		return resp, nil
	}
	if exitedNormally && len(raw) > 0 {
		if resp, err := DecodeResponse(raw); err == nil && resp.ValidateFor(req) == nil {
			eff := resp.effectiveState()
			if resp.Outcome == contract.OutcomeOK && (eff == "" || eff == contract.StateSucceeded) {
				return fail(fmt.Errorf("%w: exit %d with ok/%q", ErrResponseContradiction, exitCode, eff))
			}
			return resp, nil
		}
	}
	return fail(runErr)
}
