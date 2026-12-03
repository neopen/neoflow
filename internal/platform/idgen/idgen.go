// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package idgen 生成全局唯一标识。
package idgen

import "github.com/google/uuid"

// UUIDv7 生成按时间有序的标识，兼顾唯一性与数据库索引局部性。
type UUIDv7 struct{}

// New 生成一个 UUIDv7 字符串。
func (UUIDv7) New() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", err
	}
	return id.String(), nil
}
