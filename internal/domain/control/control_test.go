// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package control

import (
	"testing"
	"time"
)

func newRequest(t *testing.T) *Request {
	t.Helper()
	record, err := New(NewParams{
		ID: "control-1", TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		AssignmentID: "assignment-1", ExecutionID: "exec-1", CommandType: "CANCEL",
		FencingToken: 1, RequestedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return record
}

func TestControlLifecycle(t *testing.T) {
	record := newRequest(t)
	now := time.Now().UTC()
	if err := record.Accept(now); err != nil {
		t.Fatalf("Accept() error = %v", err)
	}
	if record.Status != StatusAccepted || record.Revision != 2 {
		t.Fatalf("unexpected accepted control: %+v", record)
	}
	if err := record.Complete(now, "COMPLETED", "worker stopped"); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	if record.Status != StatusCompleted || record.CompletedAt == nil || !record.Terminal() {
		t.Fatalf("unexpected completed control: %+v", record)
	}
	if err := record.Accept(now); err == nil {
		t.Fatal("expected error accepting completed control")
	}
}

func TestControlRejectAndExpire(t *testing.T) {
	rejected := newRequest(t)
	now := time.Now().UTC()
	if err := rejected.Reject(now, "INVALID_TARGET", "stale assignment"); err != nil {
		t.Fatalf("Reject() error = %v", err)
	}
	if rejected.Status != StatusRejected || rejected.RejectionCode != "INVALID_TARGET" || !rejected.Terminal() {
		t.Fatalf("unexpected rejected control: %+v", rejected)
	}

	expired := newRequest(t)
	if err := expired.Expire(now); err != nil {
		t.Fatalf("Expire() error = %v", err)
	}
	if expired.Status != StatusExpired || !expired.Terminal() {
		t.Fatalf("unexpected expired control: %+v", expired)
	}
}
