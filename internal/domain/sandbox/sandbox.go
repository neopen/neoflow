// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package sandbox 定义任务信任级别、沙箱执行要求与执行实例沙箱能力。
// 运行时隔离由 NeoTask 承担；控制面只做声明、准入与审计。
package sandbox

import (
	"encoding/json"
	"fmt"
	"strings"
)

// TrustLevel 描述任务输入与副作用的信任级别。
type TrustLevel string

// 信任级别，取值与 Shared Contracts 一致。
const (
	Trusted   TrustLevel = "TRUSTED"
	Untrusted TrustLevel = "UNTRUSTED"
)

// IsolationLevel 是最低隔离强度。
type IsolationLevel string

// 隔离强度。
const (
	IsolationProcess   IsolationLevel = "PROCESS"
	IsolationContainer IsolationLevel = "CONTAINER"
	IsolationMicroVM   IsolationLevel = "MICROVM"
)

// NetworkMode 是执行期间的网络访问模式。
type NetworkMode string

// 网络访问模式。
const (
	NetworkDenyAll   NetworkMode = "DENY_ALL"
	NetworkAllowlist NetworkMode = "ALLOWLIST"
)

// FileSystemMode 是执行期间的文件系统访问模式。
type FileSystemMode string

// 文件系统访问模式。
const (
	FileSystemEphemeral      FileSystemMode = "EPHEMERAL"
	FileSystemReadOnlyInputs FileSystemMode = "READ_ONLY_INPUTS"
)

// SecretsMode 是执行期间的凭证暴露模式。
type SecretsMode string

// 凭证暴露模式。
const (
	SecretsNone       SecretsMode = "NONE"
	SecretsTaskScoped SecretsMode = "TASK_SCOPED"
)

// NetworkPolicy 描述网络访问要求。
type NetworkPolicy struct {
	Mode         NetworkMode `json:"mode" yaml:"mode"`
	AllowedHosts []string    `json:"allowed_hosts,omitempty" yaml:"allowedHosts,omitempty"`
}

// FileSystemPolicy 描述文件系统访问要求。
type FileSystemPolicy struct {
	Mode FileSystemMode `json:"mode" yaml:"mode"`
}

// SecretsPolicy 描述凭证暴露要求。
type SecretsPolicy struct {
	Mode SecretsMode `json:"mode" yaml:"mode"`
}

// ResourceLimits 是执行资源上限；nil 表示该维度未声明。
type ResourceLimits struct {
	CPUMillicores *int64 `json:"cpu_millicores,omitempty" yaml:"cpuMillicores,omitempty"`
	MemoryBytes   *int64 `json:"memory_bytes,omitempty" yaml:"memoryBytes,omitempty"`
	DiskBytes     *int64 `json:"disk_bytes,omitempty" yaml:"diskBytes,omitempty"`
	MaxProcesses  *int   `json:"max_processes,omitempty" yaml:"maxProcesses,omitempty"`
	WallClockMS   *int64 `json:"wall_clock_ms,omitempty" yaml:"wallClockMs,omitempty"`
}

// OutputQuota 限制不可信内容产生的输出规模。
type OutputQuota struct {
	MaxBytes     *int64 `json:"max_bytes,omitempty" yaml:"maxBytes,omitempty"`
	MaxArtifacts *int   `json:"max_artifacts,omitempty" yaml:"maxArtifacts,omitempty"`
}

// Policy 是任务必须满足的沙箱执行要求。
type Policy struct {
	IsolationLevel IsolationLevel   `json:"isolation_level" yaml:"isolationLevel"`
	Network        NetworkPolicy    `json:"network" yaml:"network"`
	FileSystem     FileSystemPolicy `json:"file_system" yaml:"fileSystem"`
	Secrets        SecretsPolicy    `json:"secrets" yaml:"secrets"`
	ResourceLimits *ResourceLimits  `json:"resource_limits,omitempty" yaml:"resourceLimits,omitempty"`
	OutputQuota    *OutputQuota     `json:"output_quota,omitempty" yaml:"outputQuota,omitempty"`
}

// Support 是 NeoTask 运行时实例声明的沙箱能力范围。
type Support struct {
	SupportedIsolationLevels []IsolationLevel `json:"supported_isolation_levels"`
	SupportedNetworkModes    []NetworkMode    `json:"supported_network_modes"`
	SupportedFileSystemModes []FileSystemMode `json:"supported_file_system_modes"`
	SupportedSecretsModes    []SecretsMode    `json:"supported_secrets_modes"`
	MaxResourceLimits        *ResourceLimits  `json:"max_resource_limits,omitempty"`
	Runtime                  string           `json:"runtime,omitempty"`
	RuntimeVersion           string           `json:"runtime_version,omitempty"`
}

// ValidateTrust 校验信任级别与策略的组合关系。
func ValidateTrust(trust TrustLevel, policy *Policy) error {
	switch trust {
	case "", Trusted:
		if policy != nil {
			return policy.Validate()
		}
		return nil
	case Untrusted:
		if policy == nil {
			return fmt.Errorf("sandbox: untrusted task must declare sandbox policy")
		}
		return policy.Validate()
	default:
		return fmt.Errorf("sandbox: unknown trust level %q", trust)
	}
}

// Validate 校验策略完整性；存在即表示必须能被执行方强制执行。
func (p Policy) Validate() error {
	if !p.IsolationLevel.valid() {
		return fmt.Errorf("sandbox: unknown isolation level %q", p.IsolationLevel)
	}
	if err := p.Network.validate(); err != nil {
		return err
	}
	if !p.FileSystem.Mode.valid() {
		return fmt.Errorf("sandbox: unknown file system mode %q", p.FileSystem.Mode)
	}
	if !p.Secrets.Mode.valid() {
		return fmt.Errorf("sandbox: unknown secrets mode %q", p.Secrets.Mode)
	}
	if p.ResourceLimits != nil {
		if err := p.ResourceLimits.Validate(); err != nil {
			return err
		}
	}
	if p.OutputQuota != nil {
		if err := p.OutputQuota.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (p NetworkPolicy) validate() error {
	if !p.Mode.valid() {
		return fmt.Errorf("sandbox: unknown network mode %q", p.Mode)
	}
	if p.Mode != NetworkAllowlist {
		return nil
	}
	if len(p.AllowedHosts) == 0 {
		return fmt.Errorf("sandbox: allowlist network mode requires allowed hosts")
	}
	if len(p.AllowedHosts) > 128 {
		return fmt.Errorf("sandbox: allowed hosts must not exceed 128 entries")
	}
	seen := make(map[string]struct{}, len(p.AllowedHosts))
	for _, host := range p.AllowedHosts {
		trimmed := strings.TrimSpace(host)
		if trimmed == "" {
			return fmt.Errorf("sandbox: allowed host must not be empty")
		}
		if len(trimmed) > 255 {
			return fmt.Errorf("sandbox: allowed host must not exceed 255 characters")
		}
		if _, exists := seen[trimmed]; exists {
			return fmt.Errorf("sandbox: duplicate allowed host %q", trimmed)
		}
		seen[trimmed] = struct{}{}
	}
	return nil
}

// Validate 校验资源上限；未声明的维度保持 nil。
func (l ResourceLimits) Validate() error {
	positive := map[string]*int64{
		"cpu millicores": l.CPUMillicores,
		"memory bytes":   l.MemoryBytes,
		"disk bytes":     l.DiskBytes,
		"wall clock ms":  l.WallClockMS,
	}
	for name, value := range positive {
		if value != nil && *value <= 0 {
			return fmt.Errorf("sandbox: resource limit %s must be positive", name)
		}
	}
	if l.MaxProcesses != nil && *l.MaxProcesses <= 0 {
		return fmt.Errorf("sandbox: resource limit max processes must be positive")
	}
	return nil
}

// Validate 校验输出配额；0 是合法上限。
func (q OutputQuota) Validate() error {
	if q.MaxBytes != nil && *q.MaxBytes < 0 {
		return fmt.Errorf("sandbox: output max bytes must not be negative")
	}
	if q.MaxArtifacts != nil && *q.MaxArtifacts < 0 {
		return fmt.Errorf("sandbox: output max artifacts must not be negative")
	}
	return nil
}

// Validate 校验能力声明；空集合或非法枚举视为无效。
func (s Support) Validate() error {
	if len(s.SupportedIsolationLevels) == 0 {
		return fmt.Errorf("sandbox: supported isolation levels must not be empty")
	}
	for _, level := range s.SupportedIsolationLevels {
		if !level.valid() {
			return fmt.Errorf("sandbox: unknown supported isolation level %q", level)
		}
	}
	if len(s.SupportedNetworkModes) == 0 {
		return fmt.Errorf("sandbox: supported network modes must not be empty")
	}
	for _, mode := range s.SupportedNetworkModes {
		if !mode.valid() {
			return fmt.Errorf("sandbox: unknown supported network mode %q", mode)
		}
	}
	if len(s.SupportedFileSystemModes) == 0 {
		return fmt.Errorf("sandbox: supported file system modes must not be empty")
	}
	for _, mode := range s.SupportedFileSystemModes {
		if !mode.valid() {
			return fmt.Errorf("sandbox: unknown supported file system mode %q", mode)
		}
	}
	if len(s.SupportedSecretsModes) == 0 {
		return fmt.Errorf("sandbox: supported secrets modes must not be empty")
	}
	for _, mode := range s.SupportedSecretsModes {
		if !mode.valid() {
			return fmt.Errorf("sandbox: unknown supported secrets mode %q", mode)
		}
	}
	if s.MaxResourceLimits != nil {
		return s.MaxResourceLimits.Validate()
	}
	return nil
}

// Supports 判断能力声明是否覆盖策略要求。
func (s Support) Supports(policy Policy) bool {
	if !containsIsolation(s.SupportedIsolationLevels, policy.IsolationLevel) {
		return false
	}
	if !containsNetwork(s.SupportedNetworkModes, policy.Network.Mode) {
		return false
	}
	if !containsFileSystem(s.SupportedFileSystemModes, policy.FileSystem.Mode) {
		return false
	}
	if !containsSecrets(s.SupportedSecretsModes, policy.Secrets.Mode) {
		return false
	}
	if policy.ResourceLimits != nil && s.MaxResourceLimits != nil {
		if !s.MaxResourceLimits.covers(*policy.ResourceLimits) {
			return false
		}
	}
	return true
}

func (l ResourceLimits) covers(requested ResourceLimits) bool {
	if !withinLimit(requested.CPUMillicores, l.CPUMillicores) ||
		!withinLimit(requested.MemoryBytes, l.MemoryBytes) ||
		!withinLimit(requested.DiskBytes, l.DiskBytes) ||
		!withinLimit(requested.WallClockMS, l.WallClockMS) {
		return false
	}
	if requested.MaxProcesses != nil && l.MaxProcesses != nil && *requested.MaxProcesses > *l.MaxProcesses {
		return false
	}
	return true
}

func withinLimit(requested, maximum *int64) bool {
	if requested == nil || maximum == nil {
		return true
	}
	return *requested <= *maximum
}

// DecodeSupport 解析注册中的 sandbox_support；空值表示不具备沙箱能力。
func DecodeSupport(raw json.RawMessage) (*Support, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	var support Support
	if err := json.Unmarshal(raw, &support); err != nil {
		return nil, fmt.Errorf("sandbox: decode support: %w", err)
	}
	if err := support.Validate(); err != nil {
		return nil, err
	}
	return &support, nil
}

// Clone 返回深拷贝。
func (p *Policy) Clone() *Policy {
	if p == nil {
		return nil
	}
	clone := *p
	clone.Network.AllowedHosts = append([]string(nil), p.Network.AllowedHosts...)
	clone.ResourceLimits = p.ResourceLimits.clone()
	clone.OutputQuota = p.OutputQuota.clone()
	return &clone
}

func (l *ResourceLimits) clone() *ResourceLimits {
	if l == nil {
		return nil
	}
	clone := *l
	clone.CPUMillicores = cloneInt64(l.CPUMillicores)
	clone.MemoryBytes = cloneInt64(l.MemoryBytes)
	clone.DiskBytes = cloneInt64(l.DiskBytes)
	clone.WallClockMS = cloneInt64(l.WallClockMS)
	clone.MaxProcesses = cloneInt(l.MaxProcesses)
	return &clone
}

func (q *OutputQuota) clone() *OutputQuota {
	if q == nil {
		return nil
	}
	clone := *q
	clone.MaxBytes = cloneInt64(q.MaxBytes)
	clone.MaxArtifacts = cloneInt(q.MaxArtifacts)
	return &clone
}

func cloneInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func cloneInt(value *int) *int {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func (l IsolationLevel) valid() bool {
	switch l {
	case IsolationProcess, IsolationContainer, IsolationMicroVM:
		return true
	default:
		return false
	}
}

func (m NetworkMode) valid() bool {
	return m == NetworkDenyAll || m == NetworkAllowlist
}

func (m FileSystemMode) valid() bool {
	return m == FileSystemEphemeral || m == FileSystemReadOnlyInputs
}

func (m SecretsMode) valid() bool {
	return m == SecretsNone || m == SecretsTaskScoped
}

func containsIsolation(values []IsolationLevel, target IsolationLevel) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func containsNetwork(values []NetworkMode, target NetworkMode) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func containsFileSystem(values []FileSystemMode, target FileSystemMode) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func containsSecrets(values []SecretsMode, target SecretsMode) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
