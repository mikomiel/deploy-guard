package config_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mikomiel/deploy-guard/internal/config"
)

func TestLoadCommittedExample(t *testing.T) {
	cfg, err := config.Load(filepath.Join("..", "..", "examples", "deploy-guard.example.toml"))
	if err != nil {
		t.Fatalf("Load example: %v", err)
	}
	if cfg.Version != config.SupportedVersion {
		t.Fatalf("Version = %d, want %d", cfg.Version, config.SupportedVersion)
	}
	if cfg.Store.Driver != config.StoreDriverSQLite {
		t.Fatalf("Store.Driver = %q, want %q", cfg.Store.Driver, config.StoreDriverSQLite)
	}
	if len(cfg.Targets) != 1 || cfg.Targets[0].Name != "svc-example" {
		t.Fatalf("Targets = %+v, want single svc-example", cfg.Targets)
	}
	wantRes := []string{"host:app-01.example.test"}
	if !slices.Equal(cfg.Targets[0].Resources, wantRes) {
		t.Fatalf("Resources = %v, want %v", cfg.Targets[0].Resources, wantRes)
	}
}

func TestParsePostgresConfig(t *testing.T) {
	raw := []byte(`
version = 1
state_dir = "/var/lib/deploy-guard"
wal_path = "/var/lib/deploy-guard/wal/events.jsonl"

[store]
driver = "postgres"
postgres_dsn_file = "/run/credentials/deploy-guard/pg-dsn"

[[targets]]
name = "svc-web"
driver_command = "/usr/libexec/deploy-guard/drivers/web"
resources = ["host:b.example.test", "host:a.example.test", "host:b.example.test"]
`)
	cfg, err := config.Parse(raw)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	want := []string{"host:a.example.test", "host:b.example.test"}
	if !slices.Equal(cfg.Targets[0].Resources, want) {
		t.Fatalf("canonical Resources = %v, want %v", cfg.Targets[0].Resources, want)
	}
}

func TestParseRejectsUnknownKeyWithoutLeakingValue(t *testing.T) {
	const sentinel = "super-secret-inline-token-do-not-print"
	raw := []byte(`
version = 1
state_dir = "/var/lib/deploy-guard"
wal_path = "/var/lib/deploy-guard/wal/events.jsonl"
postgres_dsn = "` + sentinel + `"

[store]
driver = "sqlite"
sqlite_path = "/var/lib/deploy-guard/state.db"

[[targets]]
name = "svc-a"
driver_command = "/usr/libexec/deploy-guard/drivers/a"
resources = ["host:a.example.test"]
`)
	_, err := config.Parse(raw)
	if err == nil {
		t.Fatal("expected error for unknown key")
	}
	msg := err.Error()
	if !strings.Contains(msg, "postgres_dsn") {
		t.Fatalf("error %q must name unknown key postgres_dsn", msg)
	}
	if strings.Contains(msg, sentinel) {
		t.Fatalf("error %q must not leak secret value", msg)
	}
}

func TestParseValidationErrors(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "wrong version",
			raw: `
version = 2
state_dir = "/var/lib/deploy-guard"
wal_path = "/var/lib/deploy-guard/wal/events.jsonl"
[store]
driver = "sqlite"
sqlite_path = "/var/lib/deploy-guard/state.db"
[[targets]]
name = "svc-a"
driver_command = "/usr/libexec/deploy-guard/drivers/a"
resources = ["host:a.example.test"]
`,
			want: "version must be 1",
		},
		{
			name: "missing state_dir",
			raw: `
version = 1
wal_path = "/var/lib/deploy-guard/wal/events.jsonl"
[store]
driver = "sqlite"
sqlite_path = "/var/lib/deploy-guard/state.db"
[[targets]]
name = "svc-a"
driver_command = "/usr/libexec/deploy-guard/drivers/a"
resources = ["host:a.example.test"]
`,
			want: "state_dir is required",
		},
		{
			name: "relative driver_command",
			raw: `
version = 1
state_dir = "/var/lib/deploy-guard"
wal_path = "/var/lib/deploy-guard/wal/events.jsonl"
[store]
driver = "sqlite"
sqlite_path = "/var/lib/deploy-guard/state.db"
[[targets]]
name = "svc-a"
driver_command = "drivers/a"
resources = ["host:a.example.test"]
`,
			want: "must be an absolute path",
		},
		{
			name: "sqlite with postgres_dsn_file",
			raw: `
version = 1
state_dir = "/var/lib/deploy-guard"
wal_path = "/var/lib/deploy-guard/wal/events.jsonl"
[store]
driver = "sqlite"
sqlite_path = "/var/lib/deploy-guard/state.db"
postgres_dsn_file = "/run/credentials/deploy-guard/pg-dsn"
[[targets]]
name = "svc-a"
driver_command = "/usr/libexec/deploy-guard/drivers/a"
resources = ["host:a.example.test"]
`,
			want: "store.postgres_dsn_file must be empty",
		},
		{
			name: "postgres missing dsn file",
			raw: `
version = 1
state_dir = "/var/lib/deploy-guard"
wal_path = "/var/lib/deploy-guard/wal/events.jsonl"
[store]
driver = "postgres"
[[targets]]
name = "svc-a"
driver_command = "/usr/libexec/deploy-guard/drivers/a"
resources = ["host:a.example.test"]
`,
			want: "store.postgres_dsn_file is required",
		},
		{
			name: "duplicate target name",
			raw: `
version = 1
state_dir = "/var/lib/deploy-guard"
wal_path = "/var/lib/deploy-guard/wal/events.jsonl"
[store]
driver = "sqlite"
sqlite_path = "/var/lib/deploy-guard/state.db"
[[targets]]
name = "svc-a"
driver_command = "/usr/libexec/deploy-guard/drivers/a"
resources = ["host:a.example.test"]
[[targets]]
name = "svc-a"
driver_command = "/usr/libexec/deploy-guard/drivers/b"
resources = ["host:b.example.test"]
`,
			want: "duplicate target name",
		},
		{
			name: "unknown nested key",
			raw: `
version = 1
state_dir = "/var/lib/deploy-guard"
wal_path = "/var/lib/deploy-guard/wal/events.jsonl"
[store]
driver = "sqlite"
sqlite_path = "/var/lib/deploy-guard/state.db"
lease_ttl = "10m"
[[targets]]
name = "svc-a"
driver_command = "/usr/libexec/deploy-guard/drivers/a"
resources = ["host:a.example.test"]
`,
			want: "store.lease_ttl",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.Parse([]byte(tc.raw))
			if err == nil {
				t.Fatalf("expected error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.want)
			}
		})
	}
}

func TestLoadRejectsDirectoryAndOversizedFile(t *testing.T) {
	dir := t.TempDir()
	if _, err := config.Load(dir); err == nil {
		t.Fatal("expected error for directory")
	}
	big := filepath.Join(dir, "big.toml")
	if err := os.WriteFile(big, make([]byte, config.MaxConfigBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := config.Load(big); err == nil {
		t.Fatal("expected error for oversized file")
	}
}
