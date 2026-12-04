// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package sandbox

import (
	"encoding/json"
	"strings"
	"testing"
)

func int64Ptr(value int64) *int64 { return &value }
func intPtr(value int) *int       { return &value }

func validPolicy() Policy {
	return Policy{
		IsolationLevel: IsolationContainer,
		Network:        NetworkPolicy{Mode: NetworkDenyAll},
		FileSystem:     FileSystemPolicy{Mode: FileSystemReadOnlyInputs},
		Secrets:        SecretsPolicy{Mode: SecretsNone},
	}
}

func TestValidateTrust(t *testing.T) {
	policy := validPolicy()
	tests := []struct {
		name    string
		trust   TrustLevel
		policy  *Policy
		wantErr bool
	}{
		{"unspecified without policy", "", nil, false},
		{"trusted without policy", Trusted, nil, false},
		{"untrusted requires policy", Untrusted, nil, true},
		{"untrusted with policy", Untrusted, &policy, false},
		{"unknown trust", "MAYBE", nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateTrust(tt.trust, tt.policy)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ValidateTrust() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestPolicyValidateRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Policy)
	}{
		{"unknown isolation", func(p *Policy) { p.IsolationLevel = "VM" }},
		{"allowlist without hosts", func(p *Policy) { p.Network.Mode = NetworkAllowlist }},
		{"empty allowed host", func(p *Policy) {
			p.Network.Mode = NetworkAllowlist
			p.Network.AllowedHosts = []string{" "}
		}},
		{"duplicate allowed host", func(p *Policy) {
			p.Network.Mode = NetworkAllowlist
			p.Network.AllowedHosts = []string{"api.example.com", "api.example.com"}
		}},
		{"unknown file system", func(p *Policy) { p.FileSystem.Mode = "HOST" }},
		{"unknown secrets", func(p *Policy) { p.Secrets.Mode = "AMBIENT" }},
		{"non positive cpu", func(p *Policy) { p.ResourceLimits = &ResourceLimits{CPUMillicores: int64Ptr(0)} }},
		{"negative output", func(p *Policy) { p.OutputQuota = &OutputQuota{MaxBytes: int64Ptr(-1)} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy := validPolicy()
			tt.mutate(&policy)
			if err := policy.Validate(); err == nil {
				t.Fatal("Validate() error = nil, want error")
			}
		})
	}
}

func TestSupportSupports(t *testing.T) {
	support := Support{
		SupportedIsolationLevels: []IsolationLevel{IsolationProcess, IsolationContainer},
		SupportedNetworkModes:    []NetworkMode{NetworkDenyAll},
		SupportedFileSystemModes: []FileSystemMode{FileSystemReadOnlyInputs},
		SupportedSecretsModes:    []SecretsMode{SecretsNone, SecretsTaskScoped},
		MaxResourceLimits: &ResourceLimits{
			CPUMillicores: int64Ptr(2000),
			MemoryBytes:   int64Ptr(2 << 30),
			MaxProcesses:  intPtr(128),
		},
	}
	policy := validPolicy()
	policy.ResourceLimits = &ResourceLimits{
		CPUMillicores: int64Ptr(1000),
		MemoryBytes:   int64Ptr(1 << 30),
		MaxProcesses:  intPtr(64),
	}
	if !support.Supports(policy) {
		t.Fatal("Supports() = false, want true")
	}

	tooLarge := policy
	tooLarge.ResourceLimits = &ResourceLimits{CPUMillicores: int64Ptr(4000)}
	if support.Supports(tooLarge) {
		t.Fatal("Supports() = true for resource request above declared maximum")
	}

	unsupported := policy
	unsupported.Network.Mode = NetworkAllowlist
	unsupported.Network.AllowedHosts = []string{"api.example.com"}
	if support.Supports(unsupported) {
		t.Fatal("Supports() = true for unsupported network mode")
	}
}

func TestDecodeSupport(t *testing.T) {
	if support, err := DecodeSupport(nil); err != nil || support != nil {
		t.Fatalf("DecodeSupport(nil) = (%v, %v), want (nil, nil)", support, err)
	}

	raw := json.RawMessage(`{
		"supported_isolation_levels": ["CONTAINER"],
		"supported_network_modes": ["DENY_ALL"],
		"supported_file_system_modes": ["EPHEMERAL"],
		"supported_secrets_modes": ["NONE"]
	}`)
	support, err := DecodeSupport(raw)
	if err != nil {
		t.Fatalf("DecodeSupport() error = %v", err)
	}
	if support == nil || len(support.SupportedIsolationLevels) != 1 {
		t.Fatalf("DecodeSupport() = %+v, want one isolation level", support)
	}

	if _, err := DecodeSupport(json.RawMessage(`{"supported_isolation_levels":[]}`)); err == nil {
		t.Fatal("DecodeSupport() error = nil for empty isolation levels")
	}
	if _, err := DecodeSupport(json.RawMessage(`{"supported_isolation_levels":"CONTAINER"}`)); err == nil ||
		!strings.Contains(err.Error(), "decode") {
		t.Fatalf("DecodeSupport() error = %v, want decode error", err)
	}
}

func TestPolicyDigestIsCanonical(t *testing.T) {
	policy := validPolicy()
	digest, err := PolicyDigest(policy)
	if err != nil {
		t.Fatalf("PolicyDigest() error = %v", err)
	}
	if !validDigest(digest) {
		t.Fatalf("digest = %q, want sha256 hex", digest)
	}
	again, err := PolicyDigest(policy)
	if err != nil {
		t.Fatalf("PolicyDigest() error = %v", err)
	}
	if digest != again {
		t.Fatalf("digest is not stable: %s != %s", digest, again)
	}

	changed := validPolicy()
	changed.FileSystem.Mode = FileSystemEphemeral
	other, err := PolicyDigest(changed)
	if err != nil {
		t.Fatalf("PolicyDigest() error = %v", err)
	}
	if digest == other {
		t.Fatal("digest did not change when policy changed")
	}
}

func TestVerifyAttestation(t *testing.T) {
	policy := validPolicy()
	digest, err := PolicyDigest(policy)
	if err != nil {
		t.Fatalf("PolicyDigest() error = %v", err)
	}
	attestation := Attestation{
		IsolationLevel: IsolationContainer,
		NetworkMode:    NetworkDenyAll,
		FileSystemMode: FileSystemReadOnlyInputs,
		SecretsMode:    SecretsNone,
		PolicyDigest:   digest,
	}
	if err := VerifyAttestation(policy, attestation); err != nil {
		t.Fatalf("VerifyAttestation() error = %v", err)
	}

	stronger := attestation
	stronger.IsolationLevel = IsolationMicroVM
	if err := VerifyAttestation(policy, stronger); err != nil {
		t.Fatalf("stronger isolation rejected: %v", err)
	}

	weaker := attestation
	weaker.IsolationLevel = IsolationProcess
	if err := VerifyAttestation(policy, weaker); err == nil {
		t.Fatal("weaker isolation accepted")
	}

	mismatch := attestation
	mismatch.FileSystemMode = FileSystemEphemeral
	if err := VerifyAttestation(policy, mismatch); err == nil {
		t.Fatal("file system mismatch accepted")
	}

	badDigest := attestation
	badDigest.PolicyDigest = "sha256:" + strings.Repeat("0", 64)
	if err := VerifyAttestation(policy, badDigest); err == nil {
		t.Fatal("digest mismatch accepted")
	}

	secretsPolicy := validPolicy()
	secretsPolicy.Secrets.Mode = SecretsTaskScoped
	secretsDigest, err := PolicyDigest(secretsPolicy)
	if err != nil {
		t.Fatalf("PolicyDigest() error = %v", err)
	}
	noSecrets := Attestation{
		IsolationLevel: IsolationContainer,
		NetworkMode:    NetworkDenyAll,
		FileSystemMode: FileSystemReadOnlyInputs,
		SecretsMode:    SecretsNone,
		PolicyDigest:   secretsDigest,
	}
	if err := VerifyAttestation(secretsPolicy, noSecrets); err != nil {
		t.Fatalf("stronger secrets mode rejected: %v", err)
	}

	weakSecrets := noSecrets
	weakSecrets.SecretsMode = SecretsTaskScoped
	weakSecrets.PolicyDigest = digest
	if err := VerifyAttestation(policy, weakSecrets); err == nil {
		t.Fatal("weaker secrets mode accepted")
	}
}

func TestPolicyCloneIsDeep(t *testing.T) {
	policy := validPolicy()
	policy.Network.Mode = NetworkAllowlist
	policy.Network.AllowedHosts = []string{"api.example.com"}
	policy.ResourceLimits = &ResourceLimits{CPUMillicores: int64Ptr(1000)}

	clone := policy.Clone()
	clone.Network.AllowedHosts[0] = "evil.example.com"
	*clone.ResourceLimits.CPUMillicores = 2000

	if policy.Network.AllowedHosts[0] != "api.example.com" {
		t.Fatalf("clone mutation leaked into source hosts: %v", policy.Network.AllowedHosts)
	}
	if *policy.ResourceLimits.CPUMillicores != 1000 {
		t.Fatalf("clone mutation leaked into source limits: %d", *policy.ResourceLimits.CPUMillicores)
	}
}
