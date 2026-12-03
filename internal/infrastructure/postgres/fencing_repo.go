// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"fmt"
)

type fencingTokenRepository struct {
	query querier
}

func (r *fencingTokenRepository) Next(ctx context.Context, scopeID string) (int64, error) {
	var value int64
	if err := r.query.QueryRow(ctx,
		`INSERT INTO fencing_counters (scope_id, value) VALUES ($1, 1)
		 ON CONFLICT (scope_id) DO UPDATE SET value = fencing_counters.value + 1
		 RETURNING value`,
		scopeID).Scan(&value); err != nil {
		return 0, fmt.Errorf("advance fencing counter %s: %w", scopeID, err)
	}
	return value, nil
}
