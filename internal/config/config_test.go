package config_test

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/mikomiel/deploy-guard/internal/config"
)

func absPath(parts ...string) string {
	root := "/"
	if runtime.GOOS == "windows" {
		root = `C:\`
	}
	return filepath.Join(append([]string{root}, parts...)...)
}

func tomlStr(s string) string {
	return fmt.Sprintf("%q", s)
}

func TestLoadCommittedExample(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("examples/deploy-guard.example.toml uses POSIX absolute paths")
	}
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
	raw := fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s

[store]
driver = "postgres"
postgres_dsn_file = %s

[[targets]]
name = "svc-web"
driver_command = %s
resources = ["host:b.example.test", "host:a.example.test", "host:b.example.test"]
`,
		tomlStr(absPath("var", "lib", "deploy-guard")),
		tomlStr(absPath("var", "lib", "deploy-guard", "wal", "events.jsonl")),
		tomlStr(absPath("run", "credentials", "deploy-guard", "pg-dsn")),
		tomlStr(absPath("usr", "libexec", "deploy-guard", "drivers", "web")),
	)
	cfg, err := config.Parse([]byte(raw))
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
	raw := fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
postgres_dsn = %s

[store]
driver = "sqlite"
sqlite_path = %s

[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
`,
		tomlStr(absPath("var", "lib", "deploy-guard")),
		tomlStr(absPath("var", "lib", "deploy-guard", "wal", "events.jsonl")),
		tomlStr(sentinel),
		tomlStr(absPath("var", "lib", "deploy-guard", "state.db")),
		tomlStr(absPath("usr", "libexec", "deploy-guard", "drivers", "a")),
	)
	_, err := config.Parse([]byte(raw))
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

func TestParseRelativePathDoesNotEchoValue(t *testing.T) {
	const sentinel = "postgres://user:secret-pass@db.example.test/app"
	raw := fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s

[store]
driver = "postgres"
postgres_dsn_file = %s

[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
`,
		tomlStr(absPath("var", "lib", "deploy-guard")),
		tomlStr(absPath("var", "lib", "deploy-guard", "wal", "events.jsonl")),
		tomlStr(sentinel),
		tomlStr(absPath("usr", "libexec", "deploy-guard", "drivers", "a")),
	)
	_, err := config.Parse([]byte(raw))
	if err == nil {
		t.Fatal("expected error for non-absolute postgres_dsn_file")
	}
	if !strings.Contains(err.Error(), "store.postgres_dsn_file must be an absolute path") {
		t.Fatalf("error = %q, want absolute-path message", err.Error())
	}
	if strings.Contains(err.Error(), "secret-pass") {
		t.Fatalf("error %q must not echo supplied value", err.Error())
	}
}

func TestParseValidationErrors(t *testing.T) {
	stateDir := tomlStr(absPath("var", "lib", "deploy-guard"))
	walPath := tomlStr(absPath("var", "lib", "deploy-guard", "wal", "events.jsonl"))
	sqlitePath := tomlStr(absPath("var", "lib", "deploy-guard", "state.db"))
	dsnFile := tomlStr(absPath("run", "credentials", "deploy-guard", "pg-dsn"))
	drvA := tomlStr(absPath("usr", "libexec", "deploy-guard", "drivers", "a"))
	drvB := tomlStr(absPath("usr", "libexec", "deploy-guard", "drivers", "b"))

	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "wrong version",
			raw: fmt.Sprintf(`
version = 2
state_dir = %s
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
`, stateDir, walPath, sqlitePath, drvA),
			want: "version must be 1",
		},
		{
			name: "missing state_dir",
			raw: fmt.Sprintf(`
version = 1
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
`, walPath, sqlitePath, drvA),
			want: "state_dir is required",
		},
		{
			name: "relative driver_command",
			raw: fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
[[targets]]
name = "svc-a"
driver_command = "drivers/a"
resources = ["host:a.example.test"]
`, stateDir, walPath, sqlitePath),
			want: "targets[0].driver_command must be an absolute path",
		},
		{
			name: "sqlite with postgres_dsn_file",
			raw: fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
postgres_dsn_file = %s
[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
`, stateDir, walPath, sqlitePath, dsnFile, drvA),
			want: "store.postgres_dsn_file must be empty",
		},
		{
			name: "postgres missing dsn file",
			raw: fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
[store]
driver = "postgres"
[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
`, stateDir, walPath, drvA),
			want: "store.postgres_dsn_file is required",
		},
		{
			name: "duplicate target name",
			raw: fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:b.example.test"]
`, stateDir, walPath, sqlitePath, drvA, drvB),
			want: "duplicate target name",
		},
		{
			name: "invalid allowed_env",
			raw: fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
[[targets]]
name = "svc-a"
driver_command = %s
allowed_env = ["SECRET=inline"]
resources = ["host:a.example.test"]
`, stateDir, walPath, sqlitePath, drvA),
			want: "allowed_env[0] must be a valid variable name",
		},
		{
			name: "forge_poll missing forge table",
			raw: fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
[targets.trigger]
kind = "forge_poll"
interval = "30s"
`, stateDir, walPath, sqlitePath, drvA),
			want: "trigger.forge is required",
		},
		{
			name: "periodic_plan forbids forge table",
			raw: fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
[targets.trigger]
kind = "periodic_plan"
interval = "5m"
[targets.trigger.forge]
provider = "github"
owner = "org"
repo = "app"
branch = "main"
`, stateDir, walPath, sqlitePath, drvA),
			want: "trigger.forge must be omitted",
		},
		{
			name: "invalid target mode",
			raw: fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
[[targets]]
name = "svc-a"
mode = "dry_run"
driver_command = %s
resources = ["host:a.example.test"]
`, stateDir, walPath, sqlitePath, drvA),
			want: `targets[0].mode must be "shadow" or "execute"`,
		},
		{
			name: "unknown nested key",
			raw: fmt.Sprintf(`
version = 1
state_dir = %s
wal_path = %s
[store]
driver = "sqlite"
sqlite_path = %s
lease_ttl = "10m"
[[targets]]
name = "svc-a"
driver_command = %s
resources = ["host:a.example.test"]
`, stateDir, walPath, sqlitePath, drvA),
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

func TestTargetModeDefaultsToShadowAndAcceptsExecute(t *testing.T) {
	dir := t.TempDir()
	base := fmt.Sprintf(`
version = 1
state_dir = %q
wal_path = %q
[store]
driver = "sqlite"
sqlite_path = %q
[[targets]]
name = "svc-default"
driver_command = %q
resources = ["host:a.example.test"]
[[targets]]
name = "svc-exec"
mode = "execute"
driver_command = %q
resources = ["host:b.example.test"]
`, filepath.Join(dir, "state"), filepath.Join(dir, "wal.jsonl"), filepath.Join(dir, "state.db"),
		filepath.Join(dir, "drv-a"), filepath.Join(dir, "drv-b"))
	cfg, err := config.Parse([]byte(base))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Targets[0].Mode != config.TargetModeShadow || cfg.Targets[0].EffectiveMode() != config.TargetModeShadow {
		t.Fatalf("default mode = %q, want shadow", cfg.Targets[0].Mode)
	}
	if cfg.Targets[1].Mode != config.TargetModeExecute {
		t.Fatalf("explicit execute mode = %q, want execute", cfg.Targets[1].Mode)
	}
}

func TestAPIConfigValidation(t *testing.T) {
	dir := t.TempDir()
	base := fmt.Sprintf(`
version = 1
state_dir = %q
wal_path = %q
[store]
driver = "sqlite"
sqlite_path = %q
[api]
listen = "127.0.0.1:8443"
cert_file = %q
key_file = %q
ca_file = %q
[api.allowed_clients]
"agent-01" = "agent"
"op-01" = "operator"
[[targets]]
name = "svc-a"
driver_command = %q
resources = ["host:a.example.test"]
`, filepath.Join(dir, "state"), filepath.Join(dir, "wal.jsonl"), filepath.Join(dir, "state.db"),
		filepath.Join(dir, "srv.crt"), filepath.Join(dir, "srv.key"), filepath.Join(dir, "ca.crt"),
		filepath.Join(dir, "drv-a"))
	cfg, err := config.Parse([]byte(base))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.API == nil || cfg.API.AllowedClients["agent-01"] != config.ClientRoleAgent {
		t.Fatalf("unexpected API config: %+v", cfg.API)
	}
	bad := strings.Replace(base, `"agent"`, `"admin"`, 1)
	if _, err := config.Parse([]byte(bad)); err == nil || !strings.Contains(err.Error(), "allowed_clients") {
		t.Fatalf("expected invalid role error, got %v", err)
	}
	for _, badListen := range []string{":foo:bar", "example.com:", "localhost", "127.0.0.1:99999", "127.0.0.1:https"} {
		cfgBad := strings.Replace(base, `"127.0.0.1:8443"`, fmt.Sprintf("%q", badListen), 1)
		if _, err := config.Parse([]byte(cfgBad)); err == nil || !strings.Contains(err.Error(), "api.listen") {
			t.Fatalf("expected api.listen error for %q, got %v", badListen, err)
		}
	}
}
