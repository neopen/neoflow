// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package idgen

import (
	"testing"

	"github.com/google/uuid"
)

func TestUUIDv7IsValidAndUnique(t *testing.T) {
	generator := UUIDv7{}
	seen := make(map[string]struct{}, 100)
	for i := 0; i < 100; i++ {
		id, err := generator.New()
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if _, err := uuid.Parse(id); err != nil {
			t.Fatalf("invalid uuid %q: %v", id, err)
		}
		if _, duplicate := seen[id]; duplicate {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = struct{}{}
	}
}
