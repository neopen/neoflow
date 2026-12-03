// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package clock 提供可注入的时间源，便于测试确定性。
package clock

import (
	"sync"
	"time"
)

// System 返回 UTC 系统时间，便于在应用层注入统一时间源。
type System struct{}

// Now 返回当前 UTC 时间。
func (System) Now() time.Time { return time.Now().UTC() }

// Fake 是并发安全的可控时钟，用于测试。
type Fake struct {
	mu  sync.Mutex
	now time.Time
}

// NewFake 以指定时间创建可控时钟。
func NewFake(now time.Time) *Fake {
	return &Fake{now: now.UTC()}
}

// Now 返回当前设定时间。
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Advance 向前推进时间。
func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}

// Set 将时间设置为指定值。
func (f *Fake) Set(now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = now.UTC()
}
