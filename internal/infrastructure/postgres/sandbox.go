// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"encoding/json"
	"fmt"

	"github.com/neopen/neoflow/internal/domain/sandbox"
)

func nullableTrust(trust sandbox.TrustLevel) any {
	if trust == "" {
		return nil
	}
	return string(trust)
}

func encodeSandboxPolicy(policy *sandbox.Policy) (any, error) {
	if policy == nil {
		return nil, nil
	}
	raw, err := json.Marshal(policy)
	if err != nil {
		return nil, fmt.Errorf("encode sandbox policy: %w", err)
	}
	return raw, nil
}

func decodeSandboxPolicy(raw []byte) (*sandbox.Policy, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var policy sandbox.Policy
	if err := json.Unmarshal(raw, &policy); err != nil {
		return nil, fmt.Errorf("decode sandbox policy: %w", err)
	}
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	return &policy, nil
}

func decodeTrust(raw *string) sandbox.TrustLevel {
	if raw == nil {
		return ""
	}
	return sandbox.TrustLevel(*raw)
}

func encodeSandboxSupport(support json.RawMessage) any {
	if len(support) == 0 {
		return nil
	}
	return []byte(support)
}
