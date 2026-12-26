// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package config 加载并校验分层配置：默认值 < YAML 文件 < 环境变量。
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	defaultContractsBaseURL = "https://contracts.helpenx.com"
	defaultContractsVersion = "0.4.0"
)

var contractVersionPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+$`)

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
	Environment string          `yaml:"environment"`
	Server      ServerConfig    `yaml:"server"`
	Log         LogConfig       `yaml:"log"`
	Database    DatabaseConfig  `yaml:"database"`
	Contracts   ContractConfig  `yaml:"contracts"`
	Transport   TransportConfig `yaml:"transport"`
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

// ContractConfig 指定 Shared Contracts Schema 来源与消费方画像。
type ContractConfig struct {
	Dir      string `yaml:"dir"`
	Profile  string `yaml:"profile"`
	BaseURL  string `yaml:"base_url"`
	Version  string `yaml:"version"`
	CacheDir string `yaml:"cache_dir"`
}

// TransportConfig 选择跨服务消息传输适配器；当前仅实现 Redis Streams。
type TransportConfig struct {
	Redis RedisConfig `yaml:"redis"`
}

// RedisConfig 配置 Redis Streams 连接、消费组与重投策略。
type RedisConfig struct {
	URL           string   `yaml:"url"`
	Prefix        string   `yaml:"prefix"`
	ConsumerGroup string   `yaml:"consumer_group"`
	ConsumerName  string   `yaml:"consumer_name"`
	PoolSize      int      `yaml:"pool_size"`
	DialTimeout   Duration `yaml:"dial_timeout"`
	ReadTimeout   Duration `yaml:"read_timeout"`
	WriteTimeout  Duration `yaml:"write_timeout"`
	ClaimMinIdle  Duration `yaml:"claim_min_idle"`
	ReadBlock     Duration `yaml:"read_block"`
	StreamMaxLen  int64    `yaml:"stream_max_len"`
	DeliveryBatch int64    `yaml:"delivery_batch"`
	MaxDeliveries int64    `yaml:"max_deliveries"`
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
		Contracts: ContractConfig{
			Dir:      "",
			Profile:  "neoflow",
			BaseURL:  defaultContractsBaseURL,
			Version:  defaultContractsVersion,
			CacheDir: "",
		},
		Transport: TransportConfig{Redis: RedisConfig{
			Prefix:        "neoflow",
			ConsumerGroup: "neoflow",
			PoolSize:      10,
			DialTimeout:   Duration(5 * time.Second),
			ReadTimeout:   Duration(5 * time.Second),
			WriteTimeout:  Duration(5 * time.Second),
			ClaimMinIdle:  Duration(30 * time.Second),
			ReadBlock:     Duration(5 * time.Second),
			StreamMaxLen:  10000,
			DeliveryBatch: 16,
			MaxDeliveries: 5,
		}},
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
	setString("NEOFLOW_CONTRACTS_PROFILE", &cfg.Contracts.Profile)
	setString("NEOFLOW_CONTRACTS_BASE_URL", &cfg.Contracts.BaseURL)
	setString("NEOFLOW_CONTRACTS_VERSION", &cfg.Contracts.Version)
	setString("NEOFLOW_CONTRACTS_CACHE_DIR", &cfg.Contracts.CacheDir)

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

	setString("NEOFLOW_REDIS_URL", &cfg.Transport.Redis.URL)
	setString("NEOFLOW_REDIS_PREFIX", &cfg.Transport.Redis.Prefix)
	setString("NEOFLOW_REDIS_CONSUMER_GROUP", &cfg.Transport.Redis.ConsumerGroup)
	setString("NEOFLOW_REDIS_CONSUMER_NAME", &cfg.Transport.Redis.ConsumerName)
	if err := setRedisConfig(lookup, &cfg.Transport.Redis); err != nil {
		return err
	}
	cfg.Log.Level = strings.ToLower(cfg.Log.Level)
	return nil
}

func setRedisConfig(lookup func(string) (string, bool), cfg *RedisConfig) error {
	durations := map[string]*Duration{
		"NEOFLOW_REDIS_DIAL_TIMEOUT":   &cfg.DialTimeout,
		"NEOFLOW_REDIS_READ_TIMEOUT":   &cfg.ReadTimeout,
		"NEOFLOW_REDIS_WRITE_TIMEOUT":  &cfg.WriteTimeout,
		"NEOFLOW_REDIS_CLAIM_MIN_IDLE": &cfg.ClaimMinIdle,
		"NEOFLOW_REDIS_READ_BLOCK":     &cfg.ReadBlock,
	}
	for key, target := range durations {
		raw := lookupValue(lookup, key)
		if raw == "" {
			continue
		}
		d, err := time.ParseDuration(raw)
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		*target = Duration(d)
	}

	integers := map[string]*int64{
		"NEOFLOW_REDIS_STREAM_MAX_LEN": &cfg.StreamMaxLen,
		"NEOFLOW_REDIS_DELIVERY_BATCH": &cfg.DeliveryBatch,
		"NEOFLOW_REDIS_MAX_DELIVERIES": &cfg.MaxDeliveries,
	}
	for key, target := range integers {
		raw := lookupValue(lookup, key)
		if raw == "" {
			continue
		}
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		*target = n
	}

	if raw := lookupValue(lookup, "NEOFLOW_REDIS_POOL_SIZE"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil {
			return fmt.Errorf("NEOFLOW_REDIS_POOL_SIZE: %w", err)
		}
		cfg.PoolSize = int(n) //nolint:gosec // ParseInt with bitSize 32 bounds the value
	}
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
	if c.Contracts.Profile != "" && !validContractProfile(c.Contracts.Profile) {
		return fmt.Errorf("contracts.profile must contain only lowercase letters, digits, and hyphens")
	}
	if err := c.validateContracts(); err != nil {
		return err
	}
	if err := c.validateRedis(); err != nil {
		return err
	}
	return nil
}

func (c Config) validateContracts() error {
	baseURL := strings.TrimSpace(c.Contracts.BaseURL)
	parsed, err := url.Parse(baseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("contracts.base_url must be a valid http(s) URL")
	}
	version := strings.TrimSpace(c.Contracts.Version)
	if !contractVersionPattern.MatchString(version) {
		return fmt.Errorf("contracts.version must be a semantic version such as 0.4.0")
	}
	return nil
}

func validContractProfile(profile string) bool {
	if profile[0] == '-' || profile[len(profile)-1] == '-' {
		return false
	}
	for _, r := range profile {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' {
			return false
		}
	}
	return true
}

func (c Config) validateRedis() error {
	redisCfg := c.Transport.Redis
	if strings.TrimSpace(redisCfg.URL) == "" {
		return nil
	}
	if strings.TrimSpace(redisCfg.Prefix) == "" {
		return fmt.Errorf("transport.redis.prefix must not be empty")
	}
	if strings.TrimSpace(redisCfg.ConsumerGroup) == "" {
		return fmt.Errorf("transport.redis.consumer_group must not be empty")
	}
	if redisCfg.PoolSize < 1 || redisCfg.PoolSize > 100 {
		return fmt.Errorf("transport.redis.pool_size must be between 1 and 100")
	}
	durations := map[string]Duration{
		"transport.redis.dial_timeout":   redisCfg.DialTimeout,
		"transport.redis.read_timeout":   redisCfg.ReadTimeout,
		"transport.redis.write_timeout":  redisCfg.WriteTimeout,
		"transport.redis.claim_min_idle": redisCfg.ClaimMinIdle,
		"transport.redis.read_block":     redisCfg.ReadBlock,
	}
	for name, value := range durations {
		if value <= 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}
	if redisCfg.StreamMaxLen <= 0 {
		return fmt.Errorf("transport.redis.stream_max_len must be positive")
	}
	if redisCfg.DeliveryBatch <= 0 {
		return fmt.Errorf("transport.redis.delivery_batch must be positive")
	}
	if redisCfg.MaxDeliveries <= 0 {
		return fmt.Errorf("transport.redis.max_deliveries must be positive")
	}
	return nil
}

func lookupValue(lookup func(string) (string, bool), key string) string {
	if v, ok := lookup(key); ok {
		return strings.TrimSpace(v)
	}
	return ""
}
