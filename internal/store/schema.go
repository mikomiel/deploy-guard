// Package store implements the durable deploy queue and failed-deploy hold
// latch over SQLite and PostgreSQL.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

	"github.com/mikomiel/deploy-guard/internal/wal"
)

type dialect int

const (
	dialectSQLite dialect = iota
	dialectPostgres
)

// pgAdvisoryLockKey is ASCII "dg_store", used to serialize write transactions
// across PostgreSQL connections and processes.
const pgAdvisoryLockKey int64 = 0x64675f73746f7265

// fixedTimeLayout preserves nanosecond precision with fixed width so UTC text
// columns sort chronologically under byte-wise collation.
const fixedTimeLayout = "2006-01-02T15:04:05.000000000Z"

var schemaStatements = []string{
	`CREATE TABLE IF NOT EXISTS schema_migrations (
		version INTEGER PRIMARY KEY,
		applied_at TEXT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS requests (
		id TEXT PRIMARY KEY,
		created_seq BIGINT NOT NULL UNIQUE,
		caller_id TEXT NOT NULL,
		idempotency_key TEXT NOT NULL,
		class TEXT NOT NULL,
		priority INTEGER NOT NULL,
		operation TEXT NOT NULL,
		target_key TEXT NOT NULL,
		join_key TEXT NOT NULL DEFAULT '',
		caller_deploy_ref TEXT NOT NULL DEFAULT '',
		deploy_ref TEXT NOT NULL DEFAULT '',
		resources_json TEXT NOT NULL,
		state TEXT NOT NULL,
		outcome TEXT NOT NULL DEFAULT '',
		not_before TEXT NOT NULL DEFAULT '',
		reason TEXT NOT NULL DEFAULT '',
		superseded_by TEXT NOT NULL DEFAULT '',
		unresolved_plans_json TEXT NOT NULL DEFAULT '[]',
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS request_callers (
		request_id TEXT NOT NULL REFERENCES requests(id),
		caller_id TEXT NOT NULL,
		idempotency_key TEXT NOT NULL,
		canceled INTEGER NOT NULL DEFAULT 0,
		created_at TEXT NOT NULL,
		PRIMARY KEY (request_id, caller_id, idempotency_key),
		UNIQUE (caller_id, idempotency_key)
	)`,
	`CREATE TABLE IF NOT EXISTS reservations (
		resource TEXT PRIMARY KEY,
		request_id TEXT NOT NULL REFERENCES requests(id),
		acquired_at TEXT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS failed_deploys (
		target_key TEXT NOT NULL,
		ref TEXT NOT NULL,
		reason TEXT NOT NULL,
		request_id TEXT NOT NULL DEFAULT '',
		recorded_at TEXT NOT NULL,
		PRIMARY KEY (target_key, ref)
	)`,
	`CREATE TABLE IF NOT EXISTS saved_plans (
		target_key TEXT NOT NULL,
		ref TEXT NOT NULL,
		pins_json TEXT NOT NULL,
		stages_json TEXT NOT NULL,
		resources_json TEXT NOT NULL,
		recorded_at TEXT NOT NULL,
		PRIMARY KEY (target_key, ref)
	)`,
	`CREATE TABLE IF NOT EXISTS last_succeeded_deploys (
		target_key TEXT PRIMARY KEY,
		deploy_ref TEXT NOT NULL,
		terminal_seq BIGINT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS settle_origins (
		target_key TEXT PRIMARY KEY,
		repo TEXT NOT NULL,
		head_sha TEXT NOT NULL,
		origin_at TEXT NOT NULL,
		head_seen_at TEXT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS decision_records (
		entry_id TEXT PRIMARY KEY,
		seq BIGINT NOT NULL,
		recorded_at TEXT NOT NULL,
		target_key TEXT NOT NULL,
		mode TEXT NOT NULL,
		ref TEXT NOT NULL DEFAULT '',
		pins_json TEXT NOT NULL DEFAULT '{}',
		decision TEXT NOT NULL,
		reason TEXT NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_decision_records_target_time ON decision_records(target_key, recorded_at DESC, entry_id DESC)`,
	`CREATE INDEX IF NOT EXISTS idx_requests_state_prio ON requests(state, priority, created_seq)`,
	`CREATE INDEX IF NOT EXISTS idx_requests_join ON requests(join_key, state, created_seq)`,
	`CREATE INDEX IF NOT EXISTS idx_reservations_request ON reservations(request_id)`,
}

// Store persists queued requests, caller associations, reservations, and
// failed-deploy holds in SQLite or PostgreSQL.
type Store struct {
	db      *sql.DB
	dialect dialect
	wal     *wal.Log
}

// OpenSQLite opens a SQLite-backed Store, applies durability pragmas, and
// ensures schema version 1 is initialized. The caller retains ownership of
// walLog.
func OpenSQLite(ctx context.Context, dsn string, walLog *wal.Log) (*Store, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%w: empty sqlite dsn", ErrInvalidRequest)
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA foreign_keys = ON",
		"PRAGMA busy_timeout = 5000",
	}
	if dsn != ":memory:" && !strings.Contains(dsn, "mode=memory") {
		pragmas = append(pragmas,
			"PRAGMA journal_mode = WAL",
			"PRAGMA synchronous = FULL",
		)
	}
	for _, stmt := range pragmas {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return nil, errors.Join(fmt.Errorf("sqlite %s: %w", stmt, err), db.Close())
		}
	}

	s := &Store{db: db, dialect: dialectSQLite, wal: walLog}
	if err := s.initSchema(ctx); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return s, nil
}

// OpenPostgres opens a PostgreSQL-backed Store, verifies connectivity, and
// ensures schema version 1 is initialized. The caller retains ownership of
// walLog.
func OpenPostgres(ctx context.Context, dsn string, walLog *wal.Log) (*Store, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%w: empty postgres dsn", ErrInvalidRequest)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("ping postgres: %w", err), db.Close())
	}

	s := &Store{db: db, dialect: dialectPostgres, wal: walLog}
	if err := s.initSchema(ctx); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return s, nil
}

// Close closes the underlying database pool without closing the caller-owned
// WAL log.
func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) initSchema(ctx context.Context) error {
	now := time.Now().UTC().Format(fixedTimeLayout)
	return s.withWriteTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, schemaStatements[0]); err != nil {
			return fmt.Errorf("init schema migrations: %w", err)
		}
		var currentVersion int
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations").Scan(&currentVersion); err != nil {
			return fmt.Errorf("read schema version: %w", err)
		}
		for _, stmt := range schemaStatements[1:] {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("init schema: %w", err)
			}
		}
		if currentVersion == 1 {
			if _, err := tx.ExecContext(ctx, "ALTER TABLE requests ADD COLUMN caller_deploy_ref TEXT NOT NULL DEFAULT ''"); err != nil {
				return fmt.Errorf("migrate schema v1 to v2 (caller_deploy_ref): %w", err)
			}
			if _, err := tx.ExecContext(ctx, "ALTER TABLE requests ADD COLUMN deploy_ref TEXT NOT NULL DEFAULT ''"); err != nil {
				return fmt.Errorf("migrate schema v1 to v2 (deploy_ref): %w", err)
			}
		}
		for _, v := range []int{1, 2} {
			if _, err := tx.ExecContext(
				ctx,
				s.rebind("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?) ON CONFLICT (version) DO NOTHING"),
				v,
				now,
			); err != nil {
				return fmt.Errorf("record schema migration %d: %w", v, err)
			}
		}
		return nil
	})
}

func (s *Store) rebind(query string) string {
	if s.dialect != dialectPostgres {
		return query
	}
	var b strings.Builder
	b.Grow(len(query) + 8)
	n := 1
	for i := range len(query) {
		if query[i] == '?' {
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			n++
			continue
		}
		b.WriteByte(query[i])
	}
	return b.String()
}

func (s *Store) withWriteTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	if s.dialect == dialectPostgres {
		if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", pgAdvisoryLockKey); err != nil {
			return rollbackErr(fmt.Errorf("acquire advisory lock: %w", err), tx.Rollback())
		}
	}
	if err := fn(tx); err != nil {
		return rollbackErr(err, tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return rollbackErr(fmt.Errorf("commit tx: %w", err), tx.Rollback())
	}
	return nil
}

func rollbackErr(err, rbErr error) error {
	if rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
		return errors.Join(err, fmt.Errorf("rollback tx: %w", rbErr))
	}
	return err
}
