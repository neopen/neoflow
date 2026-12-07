// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/assignment"
)

type leaseRenewalRepository struct {
	query querier
}

func (r *leaseRenewalRepository) Create(ctx context.Context, item *assignment.Renewal) error {
	_, err := r.query.Exec(ctx,
		`INSERT INTO lease_renewals
			(renewal_id, assignment_id, lease_id, fencing_token, worker_instance_id,
			 requested_at, requested_expires_at, approved_expires_at, renew_count,
			 response_status, response_payload, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
		item.RenewalID, item.AssignmentID, item.LeaseID, item.FencingToken, item.WorkerInstanceID,
		item.RequestedAt, item.RequestedExpiresAt, item.ApprovedExpiresAt, item.RenewCount,
		string(item.Status), item.Response, item.CreatedAt)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: renewal %s", ports.ErrAlreadyExists, item.RenewalID)
		}
		return fmt.Errorf("insert lease renewal %s: %w", item.RenewalID, err)
	}
	return nil
}

func (r *leaseRenewalRepository) Get(ctx context.Context, renewalID string) (*assignment.Renewal, error) {
	var (
		item     assignment.Renewal
		status   string
		response []byte
	)
	if err := r.query.QueryRow(ctx,
		`SELECT renewal_id, assignment_id::text, lease_id, fencing_token, worker_instance_id,
		        requested_at, requested_expires_at, approved_expires_at, renew_count,
		        response_status, response_payload, created_at
		 FROM lease_renewals WHERE renewal_id = $1`, renewalID).
		Scan(&item.RenewalID, &item.AssignmentID, &item.LeaseID, &item.FencingToken,
			&item.WorkerInstanceID, &item.RequestedAt, &item.RequestedExpiresAt,
			&item.ApprovedExpiresAt, &item.RenewCount, &status, &response, &item.CreatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: renewal %s", ports.ErrNotFound, renewalID)
		}
		return nil, fmt.Errorf("query lease renewal %s: %w", renewalID, err)
	}
	item.Status = assignment.RenewalStatus(status)
	item.Response = response
	return &item, nil
}
