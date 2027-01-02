package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"github.com/mikomiel/deploy-guard/internal/api"
	"github.com/mikomiel/deploy-guard/internal/buildinfo"
	"github.com/mikomiel/deploy-guard/internal/daemon"
	"github.com/mikomiel/deploy-guard/internal/scope"
)

const binaryName = "deploy-guard"

type versionOutput struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type doctorOutput struct {
	Name      string `json:"name"`
	Version   string `json:"version"`
	Status    string `json:"status"`
	GoVersion string `json:"go_version"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if err := ctx.Err(); err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", binaryName, err)
		return 1
	}

	fs := flag.NewFlagSet(binaryName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {}
	showVersion := fs.Bool("version", false, "print version information as JSON")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return writeUsage(stdout, stderr)
		}
		return 2
	}

	rest := fs.Args()
	if *showVersion {
		if len(rest) != 0 {
			fmt.Fprintf(stderr, "%s: unexpected arguments with --version: %v\n", binaryName, rest)
			return 2
		}
		return writeVersionJSON(stdout, stderr)
	}

	if len(rest) == 0 {
		writeUsage(stderr, stderr)
		return 2
	}

	switch rest[0] {
	case "version":
		return versionSubcommand(rest[1:], stdout, stderr)
	case "doctor":
		return doctorSubcommand(rest[1:], stdout, stderr)
	case "daemon":
		return daemonSubcommand(ctx, rest[1:], stdout, stderr)
	case "status":
		return querySubcommand(ctx, "status", rest[1:], stdout, stderr)
	case "queue":
		return querySubcommand(ctx, "queue", rest[1:], stdout, stderr)
	case "delivery":
		return querySubcommand(ctx, "delivery", rest[1:], stdout, stderr)
	case daemon.SupervisorSubcommand:
		return supervisorSubcommand(rest[1:], stderr)
	case "help":
		if len(rest) != 1 {
			fmt.Fprintf(stderr, "%s: unexpected arguments for help: %v\n", binaryName, rest[1:])
			return 2
		}
		return writeUsage(stdout, stderr)
	default:
		fmt.Fprintf(stderr, "%s: unknown command %q\n", binaryName, rest[0])
		return 2
	}
}

func versionSubcommand(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(binaryName+" version", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {}
	short := fs.Bool("short", false, "print plain version string without JSON")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			if _, werr := fmt.Fprintf(stdout, "Usage: %s version [-short]\n\nPrint version information as JSON, or plain version with -short.\n", binaryName); werr != nil {
				fmt.Fprintf(stderr, "%s version: write usage: %v\n", binaryName, werr)
				return 1
			}
			return 0
		}
		return 2
	}
	if len(fs.Args()) != 0 {
		fmt.Fprintf(stderr, "%s version: unexpected arguments: %v\n", binaryName, fs.Args())
		return 2
	}
	if *short {
		if _, err := fmt.Fprintln(stdout, buildinfo.Version()); err != nil {
			fmt.Fprintf(stderr, "%s: write version output: %v\n", binaryName, err)
			return 1
		}
		return 0
	}
	return writeVersionJSON(stdout, stderr)
}

func doctorSubcommand(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(binaryName+" doctor", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			if _, werr := fmt.Fprintf(stdout, "Usage: %s doctor\n\nCheck local readiness and print JSON status.\n", binaryName); werr != nil {
				fmt.Fprintf(stderr, "%s doctor: write usage: %v\n", binaryName, werr)
				return 1
			}
			return 0
		}
		return 2
	}
	if len(fs.Args()) != 0 {
		fmt.Fprintf(stderr, "%s doctor: unexpected arguments: %v\n", binaryName, fs.Args())
		return 2
	}

	out := doctorOutput{
		Name:      binaryName,
		Version:   buildinfo.Version(),
		Status:    "ok",
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
	}
	if err := json.NewEncoder(stdout).Encode(out); err != nil {
		fmt.Fprintf(stderr, "%s: write json output: %v\n", binaryName, err)
		return 1
	}
	return 0
}

func daemonSubcommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(binaryName+" daemon", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {}
	configPath := fs.String("config", "", "path to TOML configuration file")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			if _, werr := fmt.Fprintf(stdout, "Usage: %s daemon --config FILE\n\nRun the deploy-guard daemon using the TOML configuration file.\n", binaryName); werr != nil {
				fmt.Fprintf(stderr, "%s daemon: write usage: %v\n", binaryName, werr)
				return 1
			}
			return 0
		}
		return 2
	}
	if len(fs.Args()) != 0 {
		fmt.Fprintf(stderr, "%s daemon: unexpected arguments: %v\n", binaryName, fs.Args())
		return 2
	}
	if *configPath == "" {
		fmt.Fprintf(stderr, "%s daemon: --config is required\n", binaryName)
		return 2
	}
	if err := daemon.RunDaemon(ctx, daemon.RunOptions{ConfigPath: *configPath}); err != nil {
		fmt.Fprintf(stderr, "%s daemon: %v\n", binaryName, err)
		return 1
	}
	return 0
}

func supervisorSubcommand(args []string, stderr io.Writer) int {
	if len(args) != 1 {
		fmt.Fprintf(stderr, "%s %s: expected exactly one scope directory\n", binaryName, daemon.SupervisorSubcommand)
		return 2
	}
	if err := scope.RunSupervisor(args[0]); err != nil {
		fmt.Fprintf(stderr, "%s %s: %v\n", binaryName, daemon.SupervisorSubcommand, err)
		return 1
	}
	return 0
}

func formatOptionalCount(v *int) string {
	if v == nil {
		return "redacted"
	}
	return strconv.Itoa(*v)
}

func querySubcommand(ctx context.Context, kind string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(binaryName+" "+kind, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {}
	addr := fs.String("addr", "", "daemon HTTPS address (host:port or https://host:port)")
	certFile := fs.String("cert", "", "path to client TLS certificate PEM")
	keyFile := fs.String("key", "", "path to client TLS private key PEM")
	caFile := fs.String("ca", "", "path to daemon CA certificate bundle PEM")
	serverName := fs.String("server-name", "", "optional TLS server name override")
	timeout := fs.Duration("timeout", 10*time.Second, "request timeout")
	asJSON := fs.Bool("json", false, "output raw JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(stdout, "Usage: %s %s --addr HOST:PORT --cert FILE --key FILE --ca FILE [--server-name NAME] [--timeout DUR] [--json]\n", binaryName, kind)
			return 0
		}
		return 2
	}
	if len(fs.Args()) != 0 {
		fmt.Fprintf(stderr, "%s %s: unexpected arguments: %v\n", binaryName, kind, fs.Args())
		return 2
	}
	if *addr == "" || *certFile == "" || *keyFile == "" || *caFile == "" {
		fmt.Fprintf(stderr, "%s %s: --addr, --cert, --key, and --ca are required\n", binaryName, kind)
		return 2
	}
	client, err := api.NewClient(api.ClientConfig{
		Addr: *addr, ServerName: *serverName, CertFile: *certFile, KeyFile: *keyFile, CAFile: *caFile, Timeout: *timeout,
	})
	if err != nil {
		fmt.Fprintf(stderr, "%s %s: %v\n", binaryName, kind, err)
		return 1
	}
	var payload any
	switch kind {
	case "status":
		st, err := client.Status(ctx)
		if err != nil {
			fmt.Fprintf(stderr, "%s status: %v\n", binaryName, err)
			return 1
		}
		if !*asJSON {
			if _, err := fmt.Fprintf(stdout, "healthy=%t needs_reconcile=%t queue=%s running=%s uncertain=%s caller=%s(%s)\n",
				st.Healthy, st.NeedsReconcile,
				formatOptionalCount(st.QueueDepth), formatOptionalCount(st.RunningCount), formatOptionalCount(st.UncertainCount),
				st.Caller.Identity, st.Caller.Role); err != nil {
				fmt.Fprintf(stderr, "%s status: write output: %v\n", binaryName, err)
				return 1
			}
			return 0
		}
		payload = st
	case "queue":
		q, err := client.Queue(ctx)
		if err != nil {
			fmt.Fprintf(stderr, "%s queue: %v\n", binaryName, err)
			return 1
		}
		if !*asJSON {
			if _, err := fmt.Fprintf(stdout, "queued=%d active=%d\n", len(q.Queue), len(q.Active)); err != nil {
				fmt.Fprintf(stderr, "%s queue: write output: %v\n", binaryName, err)
				return 1
			}
			for _, req := range q.Active {
				if _, err := fmt.Fprintf(stdout, "%s\t%s\t%s\t%s\n", req.ID, req.TargetKey, req.State, req.DeployRef); err != nil {
					fmt.Fprintf(stderr, "%s queue: write output: %v\n", binaryName, err)
					return 1
				}
			}
			return 0
		}
		payload = q
	case "delivery":
		doc, err := client.Delivery(ctx)
		if err != nil {
			fmt.Fprintf(stderr, "%s delivery: %v\n", binaryName, err)
			return 1
		}
		if !*asJSON {
			if _, err := fmt.Fprintf(stdout, "schema=%s ok=%t targets=%d\n", doc.Schema, doc.OK, len(doc.Targets)); err != nil {
				fmt.Fprintf(stderr, "%s delivery: write output: %v\n", binaryName, err)
				return 1
			}
			for name, t := range doc.Targets {
				if _, err := fmt.Fprintf(stdout, "%s\t%s\tmode=%s\tactive=%s\n", name, t.ReadState, t.Automation.Mode, t.ActiveRef); err != nil {
					fmt.Fprintf(stderr, "%s delivery: write output: %v\n", binaryName, err)
					return 1
				}
			}
			return 0
		}
		payload = doc
	}
	if err := json.NewEncoder(stdout).Encode(payload); err != nil {
		fmt.Fprintf(stderr, "%s %s: encode json: %v\n", binaryName, kind, err)
		return 1
	}
	return 0
}

func writeVersionJSON(stdout, stderr io.Writer) int {
	out := versionOutput{
		Name:    binaryName,
		Version: buildinfo.Version(),
	}
	if err := json.NewEncoder(stdout).Encode(out); err != nil {
		fmt.Fprintf(stderr, "%s: write json output: %v\n", binaryName, err)
		return 1
	}
	return 0
}

func writeUsage(out, stderr io.Writer) int {
	usage := fmt.Sprintf(
		"Usage: %s [options] [command]\n\n"+
			"Commands:\n"+
			"  version    Print version information as JSON (use -short for plain text)\n"+
			"  doctor     Check local readiness and print JSON status\n"+
			"  daemon     Run the coordinator daemon (--config FILE)\n"+
			"  status     Query read-only daemon status over mTLS\n"+
			"  queue      Query read-only queued and active requests over mTLS\n"+
			"  delivery   Query read-only delivery-status.v1 projection over mTLS\n"+
			"  help       Print this usage message\n\n"+
			"Options:\n"+
			"  -version, --version    Print version information as JSON\n"+
			"  -h, --help             Print this usage message\n",
		binaryName,
	)
	if _, err := io.WriteString(out, usage); err != nil {
		fmt.Fprintf(stderr, "%s: write usage: %v\n", binaryName, err)
		return 1
	}
	return 0
}
