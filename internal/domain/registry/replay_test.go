// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package registry

import (
	"encoding/json"
	"testing"
)

func TestEvaluateReplaySafetyUsesWorstMatch(t *testing.T) {
	raw := json.RawMessage(`[
		{"agent_id":"agent-1","agent_version":"1.0.0","replay_safety":"SAFE"},
		{"agent_id":"agent-1","agent_version":"1.0.0","replay_safety":"CONDITIONAL"},
		{"agent_id":"agent-2","agent_version":"1.0.0","replay_safety":"UNSAFE"}
	]`)
	if got := EvaluateReplaySafety(raw, "agent-1", "1.0.0"); got != ReplayConditional {
		t.Fatalf("safety = %s, want CONDITIONAL", got)
	}
	if got := EvaluateReplaySafety(raw, "agent-2", "1.0.0"); got != ReplayUnsafe {
		t.Fatalf("safety = %s, want UNSAFE", got)
	}
	single := json.RawMessage(`[{"agent_id":"agent-1","agent_version":"1.0.0","replay_safety":"SAFE"}]`)
	if got := EvaluateReplaySafety(single, "agent-1", "1.0.0"); got != ReplaySafe {
		t.Fatalf("safety = %s, want SAFE", got)
	}
}

func TestEvaluateReplaySafetyDefaultsUnknown(t *testing.T) {
	if got := EvaluateReplaySafety(nil, "agent-1", "1.0.0"); got != ReplayUnknown {
		t.Fatalf("safety = %s, want UNKNOWN", got)
	}
	raw := json.RawMessage(`[{"agent_id":"agent-1","agent_version":"1.0.0"}]`)
	if got := EvaluateReplaySafety(raw, "agent-1", "1.0.0"); got != ReplayUnknown {
		t.Fatalf("safety = %s, want UNKNOWN", got)
	}
	if got := EvaluateReplaySafety(raw, "agent-2", "1.0.0"); got != ReplayUnknown {
		t.Fatalf("safety = %s, want UNKNOWN", got)
	}
	if ReplayUnknown.AllowsAutomaticReplay() || ReplayUnsafe.AllowsAutomaticReplay() || !ReplaySafe.AllowsAutomaticReplay() {
		t.Fatal("unexpected automatic replay policy")
	}
}
