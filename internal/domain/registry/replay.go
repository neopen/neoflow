// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package registry

import (
	"encoding/json"
	"strings"
)

// ReplaySafety 是 Agent 对检查点恢复与重放的安全级别。
type ReplaySafety string

// ReplaySafety 取值，与 Shared Contracts 一致。
const (
	ReplaySafe        ReplaySafety = "SAFE"
	ReplayConditional ReplaySafety = "CONDITIONAL"
	ReplayUnsafe      ReplaySafety = "UNSAFE"
	ReplayUnknown     ReplaySafety = "UNKNOWN"
)

// AllowsAutomaticReplay 表示控制面是否可以自动重排。
func (s ReplaySafety) AllowsAutomaticReplay() bool {
	return s == ReplaySafe
}

// Valid 判断安全级别是否属于契约枚举。
func (s ReplaySafety) Valid() bool {
	switch s {
	case ReplaySafe, ReplayConditional, ReplayUnsafe, ReplayUnknown:
		return true
	default:
		return false
	}
}

type replayAdvertisement struct {
	AgentID      string `json:"agent_id"`
	AgentVersion string `json:"agent_version"`
	ReplaySafety string `json:"replay_safety"`
}

// EvaluateReplaySafety 从能力声明中提取目标 Agent 的最保守安全级别。
func EvaluateReplaySafety(raw json.RawMessage, agentID, agentVersion string) ReplaySafety {
	if len(raw) == 0 {
		return ReplayUnknown
	}
	var advertisements []replayAdvertisement
	if err := json.Unmarshal(raw, &advertisements); err != nil {
		return ReplayUnknown
	}
	worst := ReplaySafe
	found := false
	for _, advertisement := range advertisements {
		if agentID != "" && advertisement.AgentID != agentID {
			continue
		}
		if agentVersion != "" && advertisement.AgentVersion != agentVersion {
			continue
		}
		if strings.TrimSpace(advertisement.AgentID) == "" {
			continue
		}
		found = true
		value := parseReplaySafety(advertisement.ReplaySafety)
		if replayRank(value) > replayRank(worst) {
			worst = value
		}
	}
	if !found {
		return ReplayUnknown
	}
	return worst
}

func parseReplaySafety(value string) ReplaySafety {
	switch ReplaySafety(strings.ToUpper(strings.TrimSpace(value))) {
	case ReplaySafe:
		return ReplaySafe
	case ReplayConditional:
		return ReplayConditional
	case ReplayUnsafe:
		return ReplayUnsafe
	case ReplayUnknown:
		return ReplayUnknown
	default:
		return ReplayUnknown
	}
}

func replayRank(value ReplaySafety) int {
	switch value {
	case ReplaySafe:
		return 0
	case ReplayUnknown:
		return 1
	case ReplayConditional:
		return 2
	case ReplayUnsafe:
		return 3
	default:
		return 1
	}
}
