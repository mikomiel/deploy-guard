package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/buildinfo"
)

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func TestRun(t *testing.T) {
	t.Parallel()

	wantVersion := buildinfo.Version()

	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
		wantHelp   bool
		wantErrOut bool
	}{
		{
			name:       "version subcommand",
			args:       []string{"version"},
			wantCode:   0,
			wantStdout: `{"name":"deploy-guard","version":"` + wantVersion + `"}` + "\n",
		},
		{
			name:       "version double dash short flag",
			args:       []string{"version", "--short"},
			wantCode:   0,
			wantStdout: wantVersion + "\n",
		},
		{
			name:       "version single dash short flag",
			args:       []string{"version", "-short"},
			wantCode:   0,
			wantStdout: wantVersion + "\n",
		},
		{
			name:       "version help flag",
			args:       []string{"version", "--help"},
			wantCode:   0,
			wantStdout: "Usage: deploy-guard version [-short]\n\nPrint version information as JSON, or plain version with -short.\n",
		},
		{
			name:       "double dash version flag",
			args:       []string{"--version"},
			wantCode:   0,
			wantStdout: `{"name":"deploy-guard","version":"` + wantVersion + `"}` + "\n",
		},
		{
			name:       "single dash version flag",
			args:       []string{"-version"},
			wantCode:   0,
			wantStdout: `{"name":"deploy-guard","version":"` + wantVersion + `"}` + "\n",
		},
		{
			name:       "doctor subcommand",
			args:       []string{"doctor"},
			wantCode:   0,
			wantStdout: `{"name":"deploy-guard","version":"` + wantVersion + `","status":"ok","go_version":"` + runtime.Version() + `","os":"` + runtime.GOOS + `","arch":"` + runtime.GOARCH + `"}` + "\n",
		},
		{
			name:       "doctor help flag",
			args:       []string{"doctor", "--help"},
			wantCode:   0,
			wantStdout: "Usage: deploy-guard doctor\n\nCheck local readiness and print JSON status.\n",
		},
		{
			name:     "double dash help flag",
			args:     []string{"--help"},
			wantCode: 0,
			wantHelp: true,
		},
		{
			name:     "short help flag",
			args:     []string{"-h"},
			wantCode: 0,
			wantHelp: true,
		},
		{
			name:     "help subcommand",
			args:     []string{"help"},
			wantCode: 0,
			wantHelp: true,
		},
		{
			name:       "no arguments",
			args:       nil,
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "unknown subcommand",
			args:       []string{"nope"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "unknown flag",
			args:       []string{"--unknown"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "unknown version flag",
			args:       []string{"version", "--unknown"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "unknown doctor flag",
			args:       []string{"doctor", "--unknown"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "version flag with extra args",
			args:       []string{"--version", "extra"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "version subcommand with extra args",
			args:       []string{"version", "extra"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "version short flag with extra args",
			args:       []string{"version", "--short", "extra"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "doctor subcommand with extra args",
			args:       []string{"doctor", "extra"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "help subcommand with extra args",
			args:       []string{"help", "extra"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "daemon missing config flag",
			args:       []string{"daemon"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "daemon help flag",
			args:       []string{"daemon", "--help"},
			wantCode:   0,
			wantStdout: "Usage: deploy-guard daemon --config FILE\n\nRun the deploy-guard daemon using the TOML configuration file.\n",
		},
		{
			name:       "daemon with extra args",
			args:       []string{"daemon", "--config", "/tmp/cfg.toml", "extra"},
			wantCode:   2,
			wantErrOut: true,
		},
		{
			name:       "daemon invalid config path",
			args:       []string{"daemon", "--config", "/nonexistent/deploy-guard-missing.toml"},
			wantCode:   1,
			wantErrOut: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var stdout, stderr bytes.Buffer
			gotCode := run(t.Context(), tc.args, &stdout, &stderr)
			if gotCode != tc.wantCode {
				t.Fatalf("run(%v) code = %d, want %d (stdout=%q stderr=%q)", tc.args, gotCode, tc.wantCode, stdout.String(), stderr.String())
			}
			if tc.wantStdout != "" && stdout.String() != tc.wantStdout {
				t.Fatalf("run(%v) stdout = %q, want %q", tc.args, stdout.String(), tc.wantStdout)
			}
			if tc.wantHelp {
				for _, word := range []string{"version", "doctor", "help"} {
					if !strings.Contains(stdout.String(), word) {
						t.Fatalf("run(%v) usage %q missing %q", tc.args, stdout.String(), word)
					}
				}
				if stderr.Len() != 0 {
					t.Fatalf("run(%v) unexpected stderr: %q", tc.args, stderr.String())
				}
			}
			if tc.wantErrOut && stderr.Len() == 0 {
				t.Fatalf("run(%v) expected stderr output, got empty", tc.args)
			}
			if tc.wantErrOut && stdout.Len() != 0 {
				t.Fatalf("run(%v) expected empty stdout, got %q", tc.args, stdout.String())
			}
		})
	}
}

func TestRunCanceledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	var stdout, stderr bytes.Buffer
	if code := run(ctx, []string{"version"}, &stdout, &stderr); code != 1 {
		t.Fatalf("run(canceled) code = %d, want 1", code)
	}
	if stdout.Len() != 0 {
		t.Fatalf("run(canceled) stdout = %q, want empty", stdout.String())
	}
	if stderr.Len() == 0 {
		t.Fatal("run(canceled) expected stderr output, got empty")
	}
}

func TestRunWriteError(t *testing.T) {
	t.Parallel()

	for _, args := range [][]string{{"version"}, {"version", "--short"}, {"version", "--help"}, {"doctor"}, {"help"}} {
		var stderr bytes.Buffer
		if code := run(t.Context(), args, failingWriter{}, &stderr); code != 1 {
			t.Fatalf("run(%v) with failing stdout code = %d, want 1", args, code)
		}
		if stderr.Len() == 0 {
			t.Fatalf("run(%v) with failing stdout expected stderr output", args)
		}
	}
}

func TestCLIProcessBoundary(t *testing.T) {
	t.Parallel()

	goPath, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go not found in PATH")
	}

	binName := binaryName
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(t.TempDir(), binName)
	env := append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local")

	buildCmd := exec.CommandContext(t.Context(), goPath, "build", "-trimpath", "-o", binPath, ".")
	buildCmd.Env = env
	buildCmd.WaitDelay = 5 * time.Second
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}

	runCLI := func(args ...string) (int, string, string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), binPath, args...)
		cmd.Env = env
		cmd.WaitDelay = 5 * time.Second
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		if err == nil {
			return 0, stdout.String(), stderr.String()
		}
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			t.Fatalf("exec %v unexpected error: %v", args, err)
		}
		return exitErr.ExitCode(), stdout.String(), stderr.String()
	}

	code, stdout, stderr := runCLI("version")
	if code != 0 || stderr != "" {
		t.Fatalf("version: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	var ver versionOutput
	if err := json.Unmarshal([]byte(stdout), &ver); err != nil {
		t.Fatalf("version invalid JSON %q: %v", stdout, err)
	}
	if ver.Name != binaryName || ver.Version == "" {
		t.Fatalf("version unexpected payload: %+v", ver)
	}

	code, stdout, stderr = runCLI("version", "--short")
	if code != 0 || stderr != "" || stdout != ver.Version+"\n" {
		t.Fatalf("version --short: code=%d stdout=%q stderr=%q want=%q", code, stdout, stderr, ver.Version+"\n")
	}

	code, stdout, stderr = runCLI("doctor")
	if code != 0 || stderr != "" {
		t.Fatalf("doctor: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	var doc doctorOutput
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("doctor invalid JSON %q: %v", stdout, err)
	}
	if doc.Name != binaryName || doc.Version != ver.Version || doc.Status != "ok" ||
		doc.GoVersion != runtime.Version() || doc.OS != runtime.GOOS || doc.Arch != runtime.GOARCH {
		t.Fatalf("doctor unexpected payload: %+v", doc)
	}

	code, stdout, stderr = runCLI("unknown")
	if code != 2 || stdout != "" || stderr == "" {
		t.Fatalf("unknown: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}

func TestFormatOptionalCount(t *testing.T) {
	t.Parallel()
	if got := formatOptionalCount(nil); got != "redacted" {
		t.Fatalf("nil count = %q, want redacted", got)
	}
	n := 3
	if got := formatOptionalCount(&n); got != "3" {
		t.Fatalf("non-nil count = %q, want 3", got)
	}
}

func TestQuerySubcommandsRequireTLSFlagsAndCerts(t *testing.T) {
	t.Parallel()
	for _, cmd := range []string{"status", "queue", "delivery"} {
		var out, errBuf bytes.Buffer
		if code := run(context.Background(), []string{cmd}, &out, &errBuf); code != 2 {
			t.Fatalf("%s missing flags code=%d, want 2", cmd, code)
		}
		out.Reset()
		errBuf.Reset()
		if code := run(context.Background(), []string{
			cmd, "--addr", "127.0.0.1:8443", "--cert", "/nonexistent/c.crt",
			"--key", "/nonexistent/c.key", "--ca", "/nonexistent/ca.crt", "--json",
		}, &out, &errBuf); code != 1 {
			t.Fatalf("%s missing certs code=%d, want 1", cmd, code)
		}
	}
}
