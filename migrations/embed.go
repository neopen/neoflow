// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package migrations 以内嵌方式提供数据库迁移脚本，保证二进制与迁移版本同步分发。
package migrations

import "embed"

// FS 包含全部迁移脚本；只前进不回滚，修复通过新增迁移完成。
//
//go:embed *.sql
var FS embed.FS
