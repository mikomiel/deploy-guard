package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/scope"
	"github.com/mikomiel/deploy-guard/internal/secrets"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

// ErrDaemonLocked reports that another daemon instance already holds state_dir.
var ErrDaemonLocked = errors.New("daemon lock already held")

// SupervisorSubcommand is the hidden CLI subcommand launched by scope.Manager.
const SupervisorSubcommand = "_supervisor"

// RunOptions configures RunDaemon.
type RunOptions struct {
	ConfigPath        string
	SupervisorCommand string
	SupervisorArgs    []string
	SupervisorEnv     []string
	Backend           scope.Backend
	PollInterval      time.Duration
	Logger            *slog.Logger
	OnReady           func(ctx context.Context, cfg config.Config, coord *Coordinator, st *store.Store, w *wal.Log, resolver *ConfigResolver) error
}

// RunDaemon validates config before creating any state, acquires an exclusive
// lock on state_dir/daemon.lock, opens the WAL and store, reconciles, and runs
// the Coordinator until ctx is canceled.
func RunDaemon(ctx context.Context, opts RunOptions) (retErr error) {
	cfg, err := config.Load(opts.ConfigPath)
	if err != nil {
		return err
	}
	resolver, err := NewConfigResolver(cfg.Targets)
	if err != nil {
		return err
	}
	var pgDSN string
	if cfg.Store.Driver == config.StoreDriverPostgres {
		pgDSN, err = secrets.ReadSecret(cfg.Store.PostgresDSNFile)
		if err != nil {
			return fmt.Errorf("read postgres_dsn_file: %w", err)
		}
	}
	supCmd := opts.SupervisorCommand
	if supCmd == "" {
		supCmd, err = os.Executable()
		if err != nil {
			return fmt.Errorf("resolve executable: %w", err)
		}
	}
	supArgs := opts.SupervisorArgs
	if supArgs == nil {
		supArgs = []string{SupervisorSubcommand}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(os.Stderr, nil))
	}

	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return fmt.Errorf("create state_dir: %w", err)
	}
	lock, err := acquireDaemonLock(filepath.Join(cfg.StateDir, "daemon.lock"))
	if err != nil {
		return err
	}
	defer func() {
		if lerr := lock.release(); lerr != nil {
			retErr = errors.Join(retErr, lerr)
		}
	}()

	if err := os.MkdirAll(filepath.Dir(cfg.WALPath), 0o700); err != nil {
		return fmt.Errorf("create wal directory: %w", err)
	}
	if cfg.Store.Driver == config.StoreDriverSQLite {
		if err := os.MkdirAll(filepath.Dir(cfg.Store.SQLitePath), 0o700); err != nil {
			return fmt.Errorf("create sqlite directory: %w", err)
		}
	}

	walLog, err := wal.Open(cfg.WALPath)
	if err != nil {
		return fmt.Errorf("open wal: %w", err)
	}
	defer func() {
		if cerr := walLog.Close(); cerr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close wal: %w", cerr))
		}
	}()

	var st *store.Store
	switch cfg.Store.Driver {
	case config.StoreDriverSQLite:
		st, err = store.OpenSQLite(ctx, cfg.Store.SQLitePath, walLog)
	case config.StoreDriverPostgres:
		st, err = store.OpenPostgres(ctx, pgDSN, walLog)
	default:
		return fmt.Errorf("unsupported store driver %q", cfg.Store.Driver)
	}
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer func() {
		if cerr := st.Close(); cerr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close store: %w", cerr))
		}
	}()

	mgr, err := scope.NewManager(scope.Config{
		StateDir:          cfg.StateDir,
		SupervisorCommand: supCmd,
		SupervisorArgs:    supArgs,
		SupervisorEnv:     opts.SupervisorEnv,
		Backend:           opts.Backend,
	})
	if err != nil {
		return fmt.Errorf("init scope manager: %w", err)
	}

	onEvent := func(ev Event) {
		attrs := []any{
			"event", ev.Kind,
			"event_time", ev.Time.UTC().Format(time.RFC3339Nano),
		}
		if ev.RequestID != "" {
			attrs = append(attrs, "request_id", ev.RequestID)
		}
		if ev.State != "" {
			attrs = append(attrs, "state", string(ev.State))
		}
		if ev.Outcome != "" {
			attrs = append(attrs, "outcome", string(ev.Outcome))
		}
		if ev.Contention != "" {
			attrs = append(attrs, "contention", string(ev.Contention))
		}
		if ev.Reason != "" {
			attrs = append(attrs, "reason", ev.Reason)
		}
		if ev.Err != "" {
			attrs = append(attrs, "error", ev.Err)
		}
		logger.Info("coordinator_event", attrs...)
	}

	coord, err := New(Config{
		Store:        st,
		WAL:          walLog,
		Backend:      WrapScopeManager(mgr),
		Resolver:     resolver,
		Observer:     resolver,
		Logger:       slog.New(slog.DiscardHandler),
		OnEvent:      onEvent,
		PollInterval: opts.PollInterval,
	})
	if err != nil {
		return fmt.Errorf("init coordinator: %w", err)
	}

	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer func() {
		cancelWatch()
		coord.Wait()
	}()

	if opts.OnReady != nil {
		for {
			err := coord.Reconcile(watchCtx)
			if err == nil {
				break
			}
			if !errors.Is(err, errReconcileStale) || watchCtx.Err() != nil {
				if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					return nil
				}
				return err
			}
		}
		if err := opts.OnReady(watchCtx, cfg, coord, st, walLog, resolver); err != nil {
			return err
		}
	}

	runErr := coord.Run(watchCtx)
	if runErr != nil && ctx.Err() != nil && errors.Is(runErr, ctx.Err()) {
		return nil
	}
	return runErr
}
