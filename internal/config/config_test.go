// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package config

import (
	"strings"
	"testing"
	"time"
)

func lookupFrom(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := values[key]
		return v, ok
	}
}

func readFrom(files map[string]string) func(string) ([]byte, error) {
	return func(path string) ([]byte, error) {
		content, ok := files[path]
		if !ok {
			return nil, errFileNotFound
		}
		return []byte(content), nil
	}
}

type notFoundError struct{}

func (notFoundError) Error() string { return "file not found" }

var errFileNotFound = notFoundError{}

func TestDefaults(t *testing.T) {
	cfg, err := LoadWith(lookupFrom(nil), readFrom(nil))
	if err != nil {
		t.Fatalf("LoadWith() error = %v", err)
	}
	if cfg.Server.Addr != ":8080" {
		t.Errorf("addr = %q", cfg.Server.Addr)
	}
	if cfg.Server.ShutdownTimeout.Std() != 10*time.Second {
		t.Errorf("shutdown timeout = %v", cfg.Server.ShutdownTimeout.Std())
	}
	if cfg.Database.MaxConns != 10 {
		t.Errorf("max conns = %d", cfg.Database.MaxConns)
	}
	if cfg.Log.Level != "info" {
		t.Errorf("log level = %q", cfg.Log.Level)
	}
	if cfg.Contracts.Dir != "" || cfg.Contracts.Profile != "neoflow" {
		t.Errorf("unexpected contracts defaults: %+v", cfg.Contracts)
	}
	if cfg.Contracts.BaseURL != defaultContractsBaseURL || cfg.Contracts.Version != defaultContractsVersion || cfg.Contracts.CacheDir != "" {
		t.Errorf("unexpected contracts source defaults: %+v", cfg.Contracts)
	}
	if cfg.Transport.Redis.URL != "" {
		t.Errorf("redis url = %q, want empty", cfg.Transport.Redis.URL)
	}
	if cfg.Transport.Redis.Prefix != "neoflow" || cfg.Transport.Redis.ConsumerGroup != "neoflow" {
		t.Errorf("unexpected redis defaults: %+v", cfg.Transport.Redis)
	}
	if cfg.Transport.Redis.MaxDeliveries != 5 || cfg.Transport.Redis.ClaimMinIdle.Std() != 30*time.Second {
		t.Errorf("unexpected redis retry defaults: %+v", cfg.Transport.Redis)
	}
}

const yamlConfig = `
environment: production
server:
  addr: 127.0.0.1:9000
  read_header_timeout: 2s
  read_timeout: 20s
  write_timeout: 40s
  idle_timeout: 90s
  shutdown_timeout: 15s
log:
  level: warn
database:
  dsn: postgres://localhost/neoflow
  max_conns: 32
  connect_timeout: 3s
contracts:
  dir: /srv/contracts/schemas
  profile: neoflow
  base_url: https://contracts.example.com
  version: 0.4.0
  cache_dir: /var/cache/neoflow
transport:
  redis:
    url: redis://localhost:6379/0
    prefix: yaml-prefix
    consumer_group: yaml-group
`

func TestYAMLConfigOverridesDefaults(t *testing.T) {
	cfg, err := LoadWith(
		lookupFrom(map[string]string{"NEOFLOW_CONFIG": "config.yaml"}),
		readFrom(map[string]string{"config.yaml": yamlConfig}),
	)
	if err != nil {
		t.Fatalf("LoadWith() error = %v", err)
	}
	if cfg.Environment != "production" || cfg.Server.Addr != "127.0.0.1:9000" {
		t.Errorf("unexpected base config: %+v", cfg)
	}
	if cfg.Server.ReadTimeout.Std() != 20*time.Second {
		t.Errorf("read timeout = %v", cfg.Server.ReadTimeout.Std())
	}
	if cfg.Database.MaxConns != 32 || cfg.Database.ConnectTimeout.Std() != 3*time.Second {
		t.Errorf("unexpected database config: %+v", cfg.Database)
	}
	if cfg.Contracts.Dir != "/srv/contracts/schemas" || cfg.Contracts.Profile != "neoflow" {
		t.Errorf("unexpected contracts config: %+v", cfg.Contracts)
	}
	if cfg.Contracts.BaseURL != "https://contracts.example.com" || cfg.Contracts.Version != "0.4.0" || cfg.Contracts.CacheDir != "/var/cache/neoflow" {
		t.Errorf("unexpected contracts source config: %+v", cfg.Contracts)
	}
	if cfg.Transport.Redis.URL != "redis://localhost:6379/0" || cfg.Transport.Redis.Prefix != "yaml-prefix" || cfg.Transport.Redis.ConsumerGroup != "yaml-group" {
		t.Errorf("unexpected transport config: %+v", cfg.Transport.Redis)
	}
}

func TestEnvOverridesYAML(t *testing.T) {
	cfg, err := LoadWith(
		lookupFrom(map[string]string{
			"NEOFLOW_CONFIG":               "config.yaml",
			"NEOFLOW_ENV":                  "staging",
			"NEOFLOW_HTTP_ADDR":            ":7000",
			"NEOFLOW_LOG_LEVEL":            "DEBUG",
			"NEOFLOW_DB_MAX_CONNS":         "64",
			"NEOFLOW_DB_CONNECT_TIMEOUT":   "2s",
			"NEOFLOW_SHUTDOWN_TIMEOUT":     "4s",
			"NEOFLOW_CONTRACTS_PROFILE":    "penshot",
			"NEOFLOW_CONTRACTS_BASE_URL":   "https://cdn.example.com/contracts",
			"NEOFLOW_CONTRACTS_VERSION":    "0.5.0",
			"NEOFLOW_CONTRACTS_CACHE_DIR":  "/tmp/neoflow-contracts",
			"NEOFLOW_REDIS_URL":            "redis://redis:6379/1",
			"NEOFLOW_REDIS_PREFIX":         "env-prefix",
			"NEOFLOW_REDIS_CONSUMER_GROUP": "env-group",
			"NEOFLOW_REDIS_CLAIM_MIN_IDLE": "45s",
			"NEOFLOW_REDIS_MAX_DELIVERIES": "9",
			"NEOFLOW_REDIS_POOL_SIZE":      "20",
		}),
		readFrom(map[string]string{"config.yaml": yamlConfig}),
	)
	if err != nil {
		t.Fatalf("LoadWith() error = %v", err)
	}
	if cfg.Environment != "staging" || cfg.Server.Addr != ":7000" {
		t.Errorf("env did not override yaml: %+v", cfg)
	}
	if cfg.Log.Level != "debug" {
		t.Errorf("log level = %q", cfg.Log.Level)
	}
	if cfg.Database.MaxConns != 64 {
		t.Errorf("max conns = %d", cfg.Database.MaxConns)
	}
	if cfg.Database.ConnectTimeout.Std() != 2*time.Second {
		t.Errorf("connect timeout = %v", cfg.Database.ConnectTimeout.Std())
	}
	if cfg.Server.ShutdownTimeout.Std() != 4*time.Second {
		t.Errorf("shutdown timeout = %v", cfg.Server.ShutdownTimeout.Std())
	}
	if cfg.Contracts.Profile != "penshot" {
		t.Errorf("contracts profile = %q", cfg.Contracts.Profile)
	}
	if cfg.Contracts.BaseURL != "https://cdn.example.com/contracts" || cfg.Contracts.Version != "0.5.0" || cfg.Contracts.CacheDir != "/tmp/neoflow-contracts" {
		t.Errorf("contracts source env override failed: %+v", cfg.Contracts)
	}
	if cfg.Transport.Redis.URL != "redis://redis:6379/1" || cfg.Transport.Redis.Prefix != "env-prefix" {
		t.Errorf("redis env override failed: %+v", cfg.Transport.Redis)
	}
	if cfg.Transport.Redis.ConsumerGroup != "env-group" || cfg.Transport.Redis.ClaimMinIdle.Std() != 45*time.Second {
		t.Errorf("redis consumer config = %+v", cfg.Transport.Redis)
	}
	if cfg.Transport.Redis.MaxDeliveries != 9 || cfg.Transport.Redis.PoolSize != 20 {
		t.Errorf("redis retry config = %+v", cfg.Transport.Redis)
	}
}

func TestEmptyConfigFileUsesDefaults(t *testing.T) {
	cfg, err := LoadWith(
		lookupFrom(map[string]string{"NEOFLOW_CONFIG": "empty.yaml"}),
		readFrom(map[string]string{"empty.yaml": ""}),
	)
	if err != nil {
		t.Fatalf("LoadWith() error = %v", err)
	}
	if cfg.Server.Addr != ":8080" {
		t.Errorf("addr = %q", cfg.Server.Addr)
	}
}

func TestKnownFieldsRejectsUnknownKeys(t *testing.T) {
	_, err := LoadWith(
		lookupFrom(map[string]string{"NEOFLOW_CONFIG": "config.yaml"}),
		readFrom(map[string]string{"config.yaml": "unknown_key: true\n"}),
	)
	if err == nil || !strings.Contains(err.Error(), "unknown_key") {
		t.Fatalf("expected unknown field error, got %v", err)
	}
}

func TestInvalidYAMLRejected(t *testing.T) {
	_, err := LoadWith(
		lookupFrom(map[string]string{"NEOFLOW_CONFIG": "config.yaml"}),
		readFrom(map[string]string{"config.yaml": "server: ["}),
	)
	if err == nil {
		t.Fatal("expected yaml parse error")
	}
}

func TestReadConfigFileError(t *testing.T) {
	_, err := LoadWith(
		lookupFrom(map[string]string{"NEOFLOW_CONFIG": "missing.yaml"}),
		readFrom(nil),
	)
	if err == nil {
		t.Fatal("expected file read error")
	}
}

func TestInvalidValuesRejected(t *testing.T) {
	tests := map[string]map[string]string{
		"log level":         {"NEOFLOW_LOG_LEVEL": "verbose"},
		"duration":          {"NEOFLOW_SHUTDOWN_TIMEOUT": "ten seconds"},
		"zero duration":     {"NEOFLOW_SHUTDOWN_TIMEOUT": "0s"},
		"max conns int":     {"NEOFLOW_DB_MAX_CONNS": "many"},
		"max conns low":     {"NEOFLOW_DB_MAX_CONNS": "0"},
		"max conns high":    {"NEOFLOW_DB_MAX_CONNS": "1001"},
		"connect timeout":   {"NEOFLOW_DB_CONNECT_TIMEOUT": "instant"},
		"redis pool low":    {"NEOFLOW_REDIS_URL": "redis://localhost:6379/0", "NEOFLOW_REDIS_POOL_SIZE": "0"},
		"redis duration":    {"NEOFLOW_REDIS_URL": "redis://localhost:6379/0", "NEOFLOW_REDIS_CLAIM_MIN_IDLE": "soon"},
		"redis deliveries":  {"NEOFLOW_REDIS_URL": "redis://localhost:6379/0", "NEOFLOW_REDIS_MAX_DELIVERIES": "0"},
		"contracts url":     {"NEOFLOW_CONTRACTS_BASE_URL": "ftp://contracts.example.com"},
		"contracts url bad": {"NEOFLOW_CONTRACTS_BASE_URL": "not-a-url"},
		"contracts version": {"NEOFLOW_CONTRACTS_VERSION": "latest"},
	}
	for name, env := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadWith(lookupFrom(env), readFrom(nil)); err == nil {
				t.Fatalf("expected error for %v", env)
			}
		})
	}
}

func TestInvalidYAMLDurationRejected(t *testing.T) {
	_, err := LoadWith(
		lookupFrom(map[string]string{"NEOFLOW_CONFIG": "config.yaml"}),
		readFrom(map[string]string{"config.yaml": "server:\n  shutdown_timeout: 10\n"}),
	)
	if err == nil {
		t.Fatal("expected duration type error")
	}
}

func TestBlankEnvFallsBackToDefault(t *testing.T) {
	cfg, err := LoadWith(lookupFrom(map[string]string{"NEOFLOW_HTTP_ADDR": "   "}), readFrom(nil))
	if err != nil {
		t.Fatalf("LoadWith() error = %v", err)
	}
	if cfg.Server.Addr != ":8080" {
		t.Errorf("addr = %q", cfg.Server.Addr)
	}
}
