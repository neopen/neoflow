// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package clock

import (
	"testing"
	"time"
)

func TestFakeClock(t *testing.T) {
	start := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	fake := NewFake(start)

	if got := fake.Now(); !got.Equal(start) {
		t.Fatalf("Now() = %v, want %v", got, start)
	}
	fake.Advance(time.Minute)
	if got := fake.Now(); !got.Equal(start.Add(time.Minute)) {
		t.Fatalf("after Advance Now() = %v", got)
	}
	fake.Set(start)
	if got := fake.Now(); !got.Equal(start) {
		t.Fatalf("after Set Now() = %v", got)
	}
}

func TestSystemClockIsUTC(t *testing.T) {
	if got := (System{}).Now(); got.Location() != time.UTC {
		t.Fatalf("location = %v, want UTC", got.Location())
	}
}
