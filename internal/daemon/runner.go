package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mikomiel/deploy-guard/internal/api"
	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/delivery"
	"github.com/mikomiel/deploy-guard/internal/driver"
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
		level := slog.LevelInfo
		switch ev.Kind {
		case EventWALFallback:
			level = slog.LevelError
		case EventContention, EventRefused, EventUncertain, EventStoreSwapped:
			level = slog.LevelWarn
		}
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
		if ev.Detail != "" {
			attrs = append(attrs, "detail", ev.Detail)
		}
		if ev.Err != "" {
			attrs = append(attrs, "error", ev.Err)
		}
		logger.Log(ctx, level, "coordinator_event", attrs...)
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
	resolver.SetPlanStore(coord)

	triggers, err := NewTriggerRunner(TriggerConfig{
		Targets:    cfg.Targets,
		Enqueuer:   coord,
		StateStore: coord,
		PlanStore:  coord,
		PlanDriverFor: func(target string) (driver.Driver, error) {
			return resolver.ExecDriverFor(target)
		},
		OnDecision: func(rec DecisionRecord) {
			logger.Info("trigger_decision",
				"target", rec.Target,
				"mode", rec.Mode,
				"decision", string(rec.Decision),
				"ref", rec.Ref,
				"reason", rec.Reason,
			)
		},
		Logger: logger,
	})
	if err != nil {
		return fmt.Errorf("init triggers: %w", err)
	}

	var (
		apiServer *api.Server
		apiLn     net.Listener
	)
	if cfg.API != nil {
		reloader, rErr := secrets.NewTLSReloader(secrets.TLSConfigSpec{
			CertFile: cfg.API.CertFile,
			KeyFile:  cfg.API.KeyFile,
			CAFile:   cfg.API.CAFile,
		})
		if rErr != nil {
			return fmt.Errorf("init api tls: %w", rErr)
		}
		reader := &daemonAPIReader{coord: coord, targets: cfg.Targets}
		apiServer, err = api.NewServer(reloader, reader, cfg.API.AllowedClients)
		if err != nil {
			return fmt.Errorf("init api server: %w", err)
		}
		apiLn, err = net.Listen("tcp", cfg.API.Listen)
		if err != nil {
			return fmt.Errorf("listen api %q: %w", cfg.API.Listen, err)
		}
		defer func() { _ = apiLn.Close() }()
	}

	var (
		trigWG sync.WaitGroup
		apiWG  sync.WaitGroup
	)
	onReady := func(readyCtx context.Context) error {
		trigWG.Go(func() {
			if terr := triggers.Run(readyCtx); terr != nil && readyCtx.Err() == nil {
				logger.Error("trigger_runner_stopped", "error", terr.Error())
			}
		})
		if apiServer != nil && apiLn != nil {
			apiWG.Go(func() {
				if aerr := apiServer.Serve(readyCtx, apiLn); aerr != nil && readyCtx.Err() == nil {
					logger.Error("api_server_stopped", "error", aerr.Error())
				}
			})
		}
		if opts.OnReady != nil {
			return opts.OnReady(readyCtx, cfg, coord, st, walLog, resolver)
		}
		return nil
	}

	runErr := coord.RunWithReady(ctx, onReady)
	trigWG.Wait()
	apiWG.Wait()
	if runErr != nil && ctx.Err() != nil && errors.Is(runErr, ctx.Err()) {
		return nil
	}
	return runErr
}

type daemonAPIReader struct {
	coord   *Coordinator
	targets []config.TargetConfig
}

func (r *daemonAPIReader) ReadStatus(ctx context.Context) (api.StatusView, error) {
	var (
		queue          []store.Request
		active         []store.Request
		res            []store.Reservation
		healthy        bool
		needsReconcile bool
	)
	err := r.coord.withHealthyStore(func(s *store.Store) error {
		var qErr error
		if queue, qErr = s.ListQueue(ctx); qErr != nil {
			return qErr
		}
		if active, qErr = s.ListActive(ctx); qErr != nil {
			return qErr
		}
		if res, qErr = s.ListReservations(ctx); qErr != nil {
			return qErr
		}
		r.coord.mu.Lock()
		healthy, needsReconcile = r.coord.healthy, r.coord.needsReconcile
		r.coord.mu.Unlock()
		return nil
	})
	if err != nil {
		return api.StatusView{}, err
	}
	view := api.StatusView{
		Healthy:          healthy,
		NeedsReconcile:   needsReconcile,
		QueueDepth:       len(queue),
		ActiveRequestIDs: make([]string, 0, len(active)),
		Reservations:     res,
	}
	for _, req := range active {
		view.ActiveRequestIDs = append(view.ActiveRequestIDs, req.ID)
		switch req.State {
		case contract.StateRunning:
			view.RunningCount++
		case contract.StateUncertain:
			view.UncertainCount++
		}
	}
	return view, nil
}

func (r *daemonAPIReader) ReadQueue(ctx context.Context) (api.QueueResponse, error) {
	var out api.QueueResponse
	err := r.coord.withHealthyStore(func(s *store.Store) error {
		var qErr error
		if out.Queue, qErr = s.ListQueue(ctx); qErr != nil {
			return qErr
		}
		out.Active, qErr = s.ListActive(ctx)
		return qErr
	})
	return out, err
}

func (r *daemonAPIReader) ReadQueueForCaller(ctx context.Context, callerID string) (api.QueueResponse, error) {
	var out api.QueueResponse
	err := r.coord.withHealthyStore(func(s *store.Store) error {
		var qErr error
		if out.Queue, qErr = s.ListQueueForCaller(ctx, callerID); qErr != nil {
			return qErr
		}
		out.Active, qErr = s.ListActiveForCaller(ctx, callerID)
		return qErr
	})
	return out, err
}

func (r *daemonAPIReader) ListDecisions(ctx context.Context, targetKey string, limit int) ([]store.DecisionRecord, error) {
	return r.coord.ListDecisions(ctx, targetKey, limit)
}

func (r *daemonAPIReader) DeliveryStatus(ctx context.Context) (delivery.Document, error) {
	var (
		active     []store.Request
		lastBy     = make(map[string]string, len(r.targets))
		heldBy     = make(map[string][]store.FailedDeploy, len(r.targets))
		partialsBy = make(map[string][]store.Request, len(r.targets))
	)
	if err := r.coord.withHealthyStore(func(s *store.Store) error {
		var err error
		active, err = s.ListActive(ctx)
		if err != nil {
			return err
		}
		for _, t := range r.targets {
			ref, err := s.LastSucceededRef(ctx, t.Name)
			if err != nil {
				return err
			}
			lastBy[t.Name] = ref
			holds, err := s.ListFailedDeploys(ctx, t.Name)
			if err != nil {
				return err
			}
			heldBy[t.Name] = holds
			partials, err := s.ListUnresolvedPartialsSinceLastSuccess(ctx, t.Name)
			if err != nil {
				return err
			}
			partialsBy[t.Name] = partials
		}
		return nil
	}); err != nil {
		return delivery.Document{}, err
	}

	activeByTarget := make(map[string][]store.Request, len(active))
	for _, req := range active {
		activeByTarget[req.TargetKey] = append(activeByTarget[req.TargetKey], req)
	}
	docOK := true
	targets := make(map[string]delivery.TargetStatus, len(r.targets))
	for _, t := range r.targets {
		lastRef := lastBy[t.Name]
		actReqs := activeByTarget[t.Name]
		partials := partialsBy[t.Name]
		autoMode := delivery.AutomationManual
		timerEnabled := false
		timerActive := false
		if t.Trigger != nil {
			timerEnabled = true
			timerActive = true
			if t.EffectiveMode() == config.TargetModeExecute {
				autoMode = delivery.AutomationAutomatic
			} else {
				// Shadow triggers actively poll without applying changes; mark
				// automation unknown and clear docOK so ValidateDocument accepts it.
				autoMode = delivery.AutomationUnknown
				docOK = false
			}
		}
		readState := delivery.ReadStateOK
		var detail *string
		releases := make(map[string]delivery.ReleaseStatus)
		if lastRef != "" {
			if isGitSHA(lastRef) {
				ref := lastRef
				releases["default"] = delivery.ReleaseStatus{Ref: &ref}
			} else {
				msg := "non-git deploy ref cannot be represented in delivery-status.v1"
				readState = delivery.ReadStateUnknown
				detail = &msg
				docOK = false
			}
		}
		var (
			pending         *delivery.PendingAttempt
			activeRef       string
			waitingReason   *delivery.WaitingReason
			owedEffects     []string
			incompleteHosts []string
		)
		if len(partials) > 0 {
			owedSet := make(map[string]bool)
			hostSet := make(map[string]bool)
			for _, pr := range partials {
				if activeRef == "" && pr.DeployRef != "" && isGitSHA(pr.DeployRef) {
					activeRef = pr.DeployRef
				}
				for _, u := range pr.UnresolvedPlans {
					owedSet[u] = true
				}
				for _, res := range pr.Resources {
					if host, ok := strings.CutPrefix(res, "host:"); ok && host != "" {
						hostSet[host] = true
					}
				}
			}
			for u := range owedSet {
				owedEffects = append(owedEffects, u)
			}
			for h := range hostSet {
				incompleteHosts = append(incompleteHosts, h)
			}
			slices.Sort(owedEffects)
			slices.Sort(incompleteHosts)
			wr := delivery.WaitingIncompleteHosts
			waitingReason = &wr
			msg := fmt.Sprintf("%d partial/unresolved deploy(s) since last success", len(partials))
			readState = delivery.ReadStateUnknown
			detail = &msg
			docOK = false
		}
		if len(actReqs) > 1 {
			msg := fmt.Sprintf("%d concurrent active requests cannot be represented in a single pending slot", len(actReqs))
			readState = delivery.ReadStateUnknown
			detail = &msg
			docOK = false
			wr := delivery.WaitingPendingAttempt
			waitingReason = &wr
		} else if len(actReqs) == 1 {
			actReq := actReqs[0]
			if actReq.DeployRef != "" {
				if isGitSHA(actReq.DeployRef) {
					pending = &delivery.PendingAttempt{
						Ref:     actReq.DeployRef,
						Phase:   delivery.PhaseDeploy,
						Started: actReq.UpdatedAt.UTC().Format(time.RFC3339),
					}
				} else {
					msg := "non-git in-flight deploy ref cannot be represented in delivery-status.v1"
					readState = delivery.ReadStateUnknown
					detail = &msg
					docOK = false
				}
			}
			if waitingReason == nil {
				wr := delivery.WaitingPendingAttempt
				waitingReason = &wr
			}
			if actReq.State == contract.StateUncertain {
				msg := "active request is uncertain; observation or override required"
				readState = delivery.ReadStateUnknown
				detail = &msg
				docOK = false
			}
		}
		if waitingReason == nil && len(heldBy[t.Name]) > 0 {
			wr := delivery.WaitingFailedDeploy
			waitingReason = &wr
			msg := fmt.Sprintf("%d failed deploy hold(s) present", len(heldBy[t.Name]))
			if detail == nil {
				detail = &msg
			}
		}
		targets[t.Name] = delivery.TargetStatus{
			ReadState:       readState,
			Detail:          detail,
			Releases:        releases,
			Pending:         pending,
			ActiveRef:       activeRef,
			WaitingReason:   waitingReason,
			IncompleteHosts: incompleteHosts,
			OwedEffects:     owedEffects,
			Automation: delivery.AutomationState{
				Mode:         autoMode,
				TimerEnabled: &timerEnabled,
				TimerActive:  &timerActive,
			},
		}
	}
	doc := delivery.Document{
		Schema:      delivery.SchemaVersion,
		GeneratedAt: r.coord.now().UTC().Format(time.RFC3339),
		OK:          docOK,
		Targets:     targets,
	}
	if err := delivery.ValidateDocument(doc, r.coord.now().UTC()); err != nil {
		return delivery.Document{}, err
	}
	return doc, nil
}
