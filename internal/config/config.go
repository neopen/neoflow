// Package config 加载并校验分层配置：默认值 < YAML 文件 < 环境变量。
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration 让 YAML 使用与 Env 一致的 Go duration 字符串（如 10s）。
type Duration time.Duration

// Std 返回标准库时长类型。
func (d Duration) Std() time.Duration { return time.Duration(d) }

// UnmarshalYAML 按 Go duration 字符串解析，如 10s。
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	var raw string
	if err := node.Decode(&raw); err != nil {
		return fmt.Errorf("duration must be a string such as 10s: %w", err)
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

// Config 是 NeoFlow 的完整运行配置。
type Config struct {
	Environment string         `yaml:"environment"`
	Server      ServerConfig   `yaml:"server"`
	Log         LogConfig      `yaml:"log"`
	Database    DatabaseConfig `yaml:"database"`
	Contracts   ContractConfig `yaml:"contracts"`
}

// ServerConfig 控制 HTTP 服务端与关闭行为。
type ServerConfig struct {
	Addr              string   `yaml:"addr"`
	ReadHeaderTimeout Duration `yaml:"read_header_timeout"`
	ReadTimeout       Duration `yaml:"read_timeout"`
	WriteTimeout      Duration `yaml:"write_timeout"`
	IdleTimeout       Duration `yaml:"idle_timeout"`
	ShutdownTimeout   Duration `yaml:"shutdown_timeout"`
}

// LogConfig 控制结构化日志输出。
type LogConfig struct {
	Level string `yaml:"level"`
}

// DatabaseConfig 配置 PostgreSQL 连接。
type DatabaseConfig struct {
	DSN            string   `yaml:"dsn"`
	MaxConns       int32    `yaml:"max_conns"`
	ConnectTimeout Duration `yaml:"connect_timeout"`
}

// ContractConfig 指定 Shared Contracts Schema 目录。
type ContractConfig struct {
	Dir string `yaml:"dir"`
}

// Defaults 返回可直接运行的默认配置。
func Defaults() Config {
	return Config{
		Environment: "development",
		Server: ServerConfig{
			Addr:              ":8080",
			ReadHeaderTimeout: Duration(5 * time.Second),
			ReadTimeout:       Duration(30 * time.Second),
			WriteTimeout:      Duration(30 * time.Second),
			IdleTimeout:       Duration(60 * time.Second),
			ShutdownTimeout:   Duration(10 * time.Second),
		},
		Log: LogConfig{Level: "info"},
		Database: DatabaseConfig{
			MaxConns:       10,
			ConnectTimeout: Duration(5 * time.Second),
		},
		Contracts: ContractConfig{Dir: "../helpenx-shared-contracts/schemas"},
	}
}

// Load 从配置文件与环境变量加载配置。
func Load() (Config, error) {
	return LoadWith(os.LookupEnv, os.ReadFile)
}

// LoadWith 允许注入环境变量与文件读取，便于测试。
// 优先级：默认值 < YAML 文件（NEOFLOW_CONFIG） < 环境变量。
func LoadWith(lookup func(string) (string, bool), readFile func(string) ([]byte, error)) (Config, error) {
	cfg := Defaults()

	if path := lookupValue(lookup, "NEOFLOW_CONFIG"); path != "" {
		data, err := readFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("read config file %q: %w", path, err)
		}
		decoder := yaml.NewDecoder(bytes.NewReader(data))
		decoder.KnownFields(true)
		if err := decoder.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
			return Config{}, fmt.Errorf("parse config file %q: %w", path, err)
		}
	}

	if err := applyEnv(&cfg, lookup); err != nil {
		return Config{}, err
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func applyEnv(cfg *Config, lookup func(string) (string, bool)) error {
	setString := func(key string, target *string) {
		if v := lookupValue(lookup, key); v != "" {
			*target = v
		}
	}
	setString("NEOFLOW_ENV", &cfg.Environment)
	setString("NEOFLOW_HTTP_ADDR", &cfg.Server.Addr)
	setString("NEOFLOW_LOG_LEVEL", &cfg.Log.Level)
	setString("NEOFLOW_DB_DSN", &cfg.Database.DSN)
	setString("NEOFLOW_CONTRACTS_DIR", &cfg.Contracts.Dir)

	if raw := lookupValue(lookup, "NEOFLOW_SHUTDOWN_TIMEOUT"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return fmt.Errorf("NEOFLOW_SHUTDOWN_TIMEOUT: %w", err)
		}
		cfg.Server.ShutdownTimeout = Duration(d)
	}
	if raw := lookupValue(lookup, "NEOFLOW_DB_MAX_CONNS"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil {
			return fmt.Errorf("NEOFLOW_DB_MAX_CONNS: %w", err)
		}
		cfg.Database.MaxConns = int32(n) //nolint:gosec // ParseInt with bitSize 32 bounds the value
	}
	if raw := lookupValue(lookup, "NEOFLOW_DB_CONNECT_TIMEOUT"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return fmt.Errorf("NEOFLOW_DB_CONNECT_TIMEOUT: %w", err)
		}
		cfg.Database.ConnectTimeout = Duration(d)
	}
	cfg.Log.Level = strings.ToLower(cfg.Log.Level)
	return nil
}

func (c Config) validate() error {
	if strings.TrimSpace(c.Environment) == "" {
		return fmt.Errorf("environment must not be empty")
	}
	if strings.TrimSpace(c.Server.Addr) == "" {
		return fmt.Errorf("server.addr must not be empty")
	}
	durations := map[string]Duration{
		"server.read_header_timeout": c.Server.ReadHeaderTimeout,
		"server.read_timeout":        c.Server.ReadTimeout,
		"server.write_timeout":       c.Server.WriteTimeout,
		"server.idle_timeout":        c.Server.IdleTimeout,
		"server.shutdown_timeout":    c.Server.ShutdownTimeout,
		"database.connect_timeout":   c.Database.ConnectTimeout,
	}
	for name, value := range durations {
		if value <= 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}
	switch c.Log.Level {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("log.level must be one of debug, info, warn, error")
	}
	if c.Database.MaxConns < 1 || c.Database.MaxConns > 1000 {
		return fmt.Errorf("database.max_conns must be between 1 and 1000")
	}
	if strings.TrimSpace(c.Contracts.Dir) == "" {
		return fmt.Errorf("contracts.dir must not be empty")
	}
	return nil
}

func lookupValue(lookup func(string) (string, bool), key string) string {
	if v, ok := lookup(key); ok {
		return strings.TrimSpace(v)
	}
	return ""
}
