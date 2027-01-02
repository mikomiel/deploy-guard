// Package config loads and strictly validates deploy-guard TOML configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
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
	Targets  []TargetConfig `toml:"targets"`
}

// StoreConfig selects the durable queue store backend.
type StoreConfig struct {
	Driver          string `toml:"driver"`
	SQLitePath      string `toml:"sqlite_path"`
	PostgresDSNFile string `toml:"postgres_dsn_file"`
}

// TargetConfig configures one managed deployment target.
type TargetConfig struct {
	Name          string   `toml:"name"`
	DriverCommand string   `toml:"driver_command"`
	DriverArgs    []string `toml:"driver_args"`
	AllowedEnv    []string `toml:"allowed_env"`
	Resources     []string `toml:"resources"`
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
