// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package version 保存构建时注入的版本信息。
package version

// 由构建流程通过 -ldflags 注入。
var (
	Version   = "dev"
	Commit    = "unknown"
	BuildDate = "unknown"
)

// Info 是进程的构建版本信息。
type Info struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildDate string `json:"build_date"`
}

// Get 返回当前构建信息副本。
func Get() Info {
	return Info{Version: Version, Commit: Commit, BuildDate: BuildDate}
}
