// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package sandbox

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// Attestation 是执行方回报的实际隔离措施。
type Attestation struct {
	IsolationLevel IsolationLevel `json:"isolation_level"`
	NetworkMode    NetworkMode    `json:"network_mode"`
	FileSystemMode FileSystemMode `json:"file_system_mode"`
	SecretsMode    SecretsMode    `json:"secrets_mode"`
	Runtime        string         `json:"runtime,omitempty"`
	PolicyDigest   string         `json:"policy_digest"`
}

// Validate 校验证明自身完整性。
func (a Attestation) Validate() error {
	if !a.IsolationLevel.valid() {
		return fmt.Errorf("sandbox: attestation has unknown isolation level %q", a.IsolationLevel)
	}
	if !a.NetworkMode.valid() {
		return fmt.Errorf("sandbox: attestation has unknown network mode %q", a.NetworkMode)
	}
	if !a.FileSystemMode.valid() {
		return fmt.Errorf("sandbox: attestation has unknown file system mode %q", a.FileSystemMode)
	}
	if !a.SecretsMode.valid() {
		return fmt.Errorf("sandbox: attestation has unknown secrets mode %q", a.SecretsMode)
	}
	if !validDigest(a.PolicyDigest) {
		return fmt.Errorf("sandbox: attestation policy digest must be sha256:<64 hex>")
	}
	return nil
}

// VerifyAttestation 校验证明不得弱于下发策略，且策略摘要一致。
func VerifyAttestation(policy Policy, attestation Attestation) error {
	if err := attestation.Validate(); err != nil {
		return err
	}
	if isolationRank(attestation.IsolationLevel) < isolationRank(policy.IsolationLevel) {
		return fmt.Errorf("sandbox: attestation isolation %s is weaker than policy %s",
			attestation.IsolationLevel, policy.IsolationLevel)
	}
	if policy.Network.Mode == NetworkDenyAll && attestation.NetworkMode != NetworkDenyAll {
		return fmt.Errorf("sandbox: attestation network %s is weaker than policy %s",
			attestation.NetworkMode, policy.Network.Mode)
	}
	if attestation.FileSystemMode != policy.FileSystem.Mode {
		return fmt.Errorf("sandbox: attestation file system %s does not match policy %s",
			attestation.FileSystemMode, policy.FileSystem.Mode)
	}
	if policy.Secrets.Mode == SecretsNone && attestation.SecretsMode != SecretsNone {
		return fmt.Errorf("sandbox: attestation secrets %s is weaker than policy %s",
			attestation.SecretsMode, policy.Secrets.Mode)
	}
	digest, err := PolicyDigest(policy)
	if err != nil {
		return err
	}
	if attestation.PolicyDigest != digest {
		return fmt.Errorf("sandbox: attestation policy digest does not match policy")
	}
	return nil
}

// PolicyDigest 返回策略的规范化 SHA-256 摘要。
// 规范化规则：UTF-8、紧凑 JSON、对象键按字典序排序、省略未声明字段。
func PolicyDigest(policy Policy) (string, error) {
	raw, err := json.Marshal(policy)
	if err != nil {
		return "", fmt.Errorf("sandbox: marshal policy: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return "", fmt.Errorf("sandbox: canonicalize policy: %w", err)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("sandbox: canonicalize policy: %w", err)
	}
	sum := sha256.Sum256(canonical)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func isolationRank(level IsolationLevel) int {
	switch level {
	case IsolationProcess:
		return 1
	case IsolationContainer:
		return 2
	case IsolationMicroVM:
		return 3
	default:
		return 0
	}
}

func validDigest(value string) bool {
	const prefix = "sha256:"
	if !strings.HasPrefix(value, prefix) {
		return false
	}
	encoded := strings.TrimPrefix(value, prefix)
	if len(encoded) != 64 {
		return false
	}
	_, err := hex.DecodeString(encoded)
	return err == nil
}
