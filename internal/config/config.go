// Package config loads and strictly validates deploy-guard TOML configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/pelletier/go-toml/v2"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

const (
	// SupportedVersion is the only accepted configuration schema version.
	SupportedVersion = 1
	// MaxConfigBytes caps configuration file reads.
	MaxConfigBytes = 1 << 20
)

const (
	StoreDriverSQLite   = "sqlite"
	StoreDriverPostgres = "postgres"
)

// Config holds the strict TOML configuration consumed by the daemon.
// Secrets are referenced only as file paths, never inline values.
type Config struct {
	Version  int            `toml:"version"`
	StateDir string         `toml:"state_dir"`
	WALPath  string         `toml:"wal_path"`
	Store    StoreConfig    `toml:"store"`
	API      *APIConfig     `toml:"api"`
	Targets  []TargetConfig `toml:"targets"`
}

const (
	ClientRoleAgent    = "agent"
	ClientRoleOperator = "operator"
)

// APIConfig configures the optional read-only mutual-TLS daemon API.
type APIConfig struct {
	Listen         string            `toml:"listen"`
	CertFile       string            `toml:"cert_file"`
	KeyFile        string            `toml:"key_file"`
	CAFile         string            `toml:"ca_file"`
	AllowedClients map[string]string `toml:"allowed_clients"`
}

// StoreConfig selects the durable queue store backend.
type StoreConfig struct {
	Driver          string `toml:"driver"`
	SQLitePath      string `toml:"sqlite_path"`
	PostgresDSNFile string `toml:"postgres_dsn_file"`
}

const (
	TriggerKindForgePoll    = "forge_poll"
	TriggerKindPeriodicPlan = "periodic_plan"
	ForgeProviderGitHub     = "github"
	ForgeProviderForgejo    = "forgejo"
	TargetModeShadow        = "shadow"
	TargetModeExecute       = "execute"
)

// TargetConfig configures one managed deployment target.
type TargetConfig struct {
	Name          string         `toml:"name"`
	Mode          string         `toml:"mode"`
	DriverCommand string         `toml:"driver_command"`
	DriverArgs    []string       `toml:"driver_args"`
	AllowedEnv    []string       `toml:"allowed_env"`
	Resources     []string       `toml:"resources"`
	Trigger       *TriggerConfig `toml:"trigger"`
}

// EffectiveMode returns the target's execution mode, defaulting to shadow.
func (t TargetConfig) EffectiveMode() string {
	if t.Mode == "" {
		return TargetModeShadow
	}
	return t.Mode
}

// TriggerConfig configures automatic admission polling for one target.
type TriggerConfig struct {
	Kind     string       `toml:"kind"`
	Interval string       `toml:"interval"`
	Forge    *ForgeConfig `toml:"forge"`
}

// ForgeConfig configures read-only forge polling for a forge_poll target.
// Tokens are referenced only as file paths, never inline values.
type ForgeConfig struct {
	Provider        string `toml:"provider"`
	BaseURL         string `toml:"base_url"`
	Owner           string `toml:"owner"`
	Repo            string `toml:"repo"`
	Branch          string `toml:"branch"`
	TokenFile       string `toml:"token_file"`
	SettleSeconds   int    `toml:"settle_seconds"`
	MaxDelaySeconds int    `toml:"max_delay_seconds"`
}

// Load reads, strictly decodes, and validates a TOML configuration file.
func Load(path string) (Config, error) {
	if !validPathText(path) {
		return Config{}, fmt.Errorf("config: invalid path")
	}
	// Stat before open so FIFOs and directories fail without blocking on Unix.
	info, err := os.Stat(path)
	if err != nil {
		return Config{}, fmt.Errorf("config: stat %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return Config{}, fmt.Errorf("config: %q is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("config: open %q: %w", path, err)
	}
	defer func() { _ = f.Close() }() // read-only handle

	finfo, err := f.Stat()
	if err != nil {
		return Config{}, fmt.Errorf("config: stat %q: %w", path, err)
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(info, finfo) {
		return Config{}, fmt.Errorf("config: %q changed or is not a regular file", path)
	}

	data, err := io.ReadAll(io.LimitReader(f, MaxConfigBytes+1))
	if err != nil {
		return Config{}, fmt.Errorf("config: read %q: %w", path, err)
	}
	if len(data) > MaxConfigBytes {
		return Config{}, fmt.Errorf("config: %q exceeds %d bytes", path, MaxConfigBytes)
	}
	return Parse(data)
}

// Parse strictly decodes and validates TOML configuration bytes.
// Unknown keys are rejected by naming the key and position without echoing its value.
func Parse(data []byte) (Config, error) {
	var cfg Config
	dec := toml.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		var missing *toml.StrictMissingError
		if errors.As(err, &missing) {
			parts := make([]string, 0, len(missing.Errors))
			for _, e := range missing.Errors {
				row, col := e.Position()
				key := strings.Join(e.Key(), ".")
				if key == "" {
					key = "<root>"
				}
				parts = append(parts, fmt.Sprintf("%s (line %d, col %d)", key, row, col))
			}
			return Config{}, fmt.Errorf("config: unknown key(s): %s", strings.Join(parts, ", "))
		}
		var decErr *toml.DecodeError
		if errors.As(err, &decErr) {
			row, col := decErr.Position()
			return Config{}, fmt.Errorf("config: parse error at line %d, col %d: %s", row, col, decErr.Error())
		}
		return Config{}, fmt.Errorf("config: decode error: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks required fields, schema version, absolute paths, and targets.
func (c *Config) Validate() error {
	if c.Version != SupportedVersion {
		return fmt.Errorf("config: version must be %d, got %d", SupportedVersion, c.Version)
	}
	if err := requireAbsPath("state_dir", c.StateDir); err != nil {
		return err
	}
	if err := requireAbsPath("wal_path", c.WALPath); err != nil {
		return err
	}
	switch c.Store.Driver {
	case StoreDriverSQLite:
		if err := requireAbsPath("store.sqlite_path", c.Store.SQLitePath); err != nil {
			return err
		}
		if c.Store.PostgresDSNFile != "" {
			return fmt.Errorf("config: store.postgres_dsn_file must be empty when store.driver is %q", StoreDriverSQLite)
		}
	case StoreDriverPostgres:
		if err := requireAbsPath("store.postgres_dsn_file", c.Store.PostgresDSNFile); err != nil {
			return err
		}
		if c.Store.SQLitePath != "" {
			return fmt.Errorf("config: store.sqlite_path must be empty when store.driver is %q", StoreDriverPostgres)
		}
	case "":
		return fmt.Errorf("config: store.driver is required")
	default:
		return fmt.Errorf("config: unsupported store.driver %q (want %q or %q)", c.Store.Driver, StoreDriverSQLite, StoreDriverPostgres)
	}
	if c.API != nil {
		if err := validateAPI(c.API); err != nil {
			return err
		}
	}
	if len(c.Targets) == 0 {
		return fmt.Errorf("config: at least one target is required")
	}
	seen := make(map[string]bool, len(c.Targets))
	for i := range c.Targets {
		t := &c.Targets[i]
		if !validName(t.Name) {
			return fmt.Errorf("config: targets[%d].name must be non-empty without whitespace or control characters", i)
		}
		if seen[t.Name] {
			return fmt.Errorf("config: duplicate target name %q", t.Name)
		}
		seen[t.Name] = true
		switch t.Mode {
		case "":
			t.Mode = TargetModeShadow
		case TargetModeShadow, TargetModeExecute:
		default:
			return fmt.Errorf("config: targets[%d].mode must be %q or %q, got %q", i, TargetModeShadow, TargetModeExecute, t.Mode)
		}
		if err := requireAbsPath(fmt.Sprintf("targets[%d].driver_command", i), t.DriverCommand); err != nil {
			return err
		}
		for j, arg := range t.DriverArgs {
			if strings.ContainsRune(arg, '\x00') {
				return fmt.Errorf("config: targets[%d].driver_args[%d] contains NUL byte", i, j)
			}
		}
		for j, envKey := range t.AllowedEnv {
			if !validName(envKey) || strings.ContainsRune(envKey, '=') {
				return fmt.Errorf("config: targets[%d].allowed_env[%d] must be a valid variable name", i, j)
			}
		}
		if len(t.Resources) == 0 {
			return fmt.Errorf("config: targets[%d].resources must not be empty", i)
		}
		canon, err := contract.CanonicalResources(t.Resources...)
		if err != nil {
			return fmt.Errorf("config: targets[%d].resources: %w", i, err)
		}
		t.Resources = canon
		if t.Trigger != nil {
			if err := validateTrigger(i, t.Trigger); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateAPI(a *APIConfig) error {
	if !validPathText(a.Listen) {
		return fmt.Errorf("config: api.listen must be a valid host:port address")
	}
	_, portStr, err := net.SplitHostPort(a.Listen)
	if err != nil {
		return fmt.Errorf("config: api.listen must be a valid host:port address: %w", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("config: api.listen port %q must be between 0 and 65535", portStr)
	}
	if err := requireAbsPath("api.cert_file", a.CertFile); err != nil {
		return err
	}
	if err := requireAbsPath("api.key_file", a.KeyFile); err != nil {
		return err
	}
	if err := requireAbsPath("api.ca_file", a.CAFile); err != nil {
		return err
	}
	if len(a.AllowedClients) == 0 {
		return fmt.Errorf("config: api.allowed_clients must declare at least one client identity")
	}
	for id, role := range a.AllowedClients {
		if !validName(id) {
			return fmt.Errorf("config: api.allowed_clients contains invalid identity %q", id)
		}
		if role != ClientRoleAgent && role != ClientRoleOperator {
			return fmt.Errorf("config: api.allowed_clients[%q] must be %q or %q, got %q", id, ClientRoleAgent, ClientRoleOperator, role)
		}
	}
	return nil
}

func validateTrigger(i int, tr *TriggerConfig) error {
	prefix := fmt.Sprintf("config: targets[%d].trigger", i)
	if tr.Interval == "" {
		return fmt.Errorf("%s.interval is required", prefix)
	}
	dur, err := time.ParseDuration(tr.Interval)
	if err != nil || dur <= 0 {
		return fmt.Errorf("%s.interval must be a positive duration", prefix)
	}
	switch tr.Kind {
	case TriggerKindForgePoll:
		if tr.Forge == nil {
			return fmt.Errorf("%s.forge is required when kind is %q", prefix, TriggerKindForgePoll)
		}
		f := tr.Forge
		switch f.Provider {
		case ForgeProviderGitHub:
		case ForgeProviderForgejo:
			if strings.TrimSpace(f.BaseURL) == "" {
				return fmt.Errorf("%s.forge.base_url is required for %q", prefix, ForgeProviderForgejo)
			}
		default:
			return fmt.Errorf("%s.forge.provider must be %q or %q", prefix, ForgeProviderGitHub, ForgeProviderForgejo)
		}
		if !validName(f.Owner) || !validName(f.Repo) || !validName(f.Branch) {
			return fmt.Errorf("%s.forge owner, repo, and branch must be non-empty without whitespace", prefix)
		}
		if f.TokenFile != "" {
			if err := requireAbsPath(fmt.Sprintf("targets[%d].trigger.forge.token_file", i), f.TokenFile); err != nil {
				return err
			}
		}
		if f.SettleSeconds < 0 || f.MaxDelaySeconds < 0 {
			return fmt.Errorf("%s.forge settle_seconds and max_delay_seconds must be >= 0", prefix)
		}
		if f.MaxDelaySeconds > 0 && f.MaxDelaySeconds < f.SettleSeconds {
			return fmt.Errorf("%s.forge max_delay_seconds must be >= settle_seconds", prefix)
		}
	case TriggerKindPeriodicPlan:
		if tr.Forge != nil {
			return fmt.Errorf("%s.forge must be omitted when kind is %q", prefix, TriggerKindPeriodicPlan)
		}
	default:
		return fmt.Errorf("%s.kind must be %q or %q", prefix, TriggerKindForgePoll, TriggerKindPeriodicPlan)
	}
	return nil
}

func requireAbsPath(field, p string) error {
	if p == "" {
		return fmt.Errorf("config: %s is required", field)
	}
	if !validPathText(p) {
		return fmt.Errorf("config: %s contains control characters or surrounding whitespace", field)
	}
	if !filepath.IsAbs(p) {
		return fmt.Errorf("config: %s must be an absolute path", field)
	}
	return nil
}

func validPathText(p string) bool {
	return p != "" && strings.TrimSpace(p) == p && !strings.ContainsFunc(p, unicode.IsControl)
}

func validName(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	})
}
