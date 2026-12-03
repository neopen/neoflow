// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package health

import (
	"context"
	"errors"
	"testing"
	"time"
)

type stubChecker struct {
	name string
	err  error
}

func (s stubChecker) Name() string { return s.name }

func (s stubChecker) Check(context.Context) error { return s.err }

func TestCheckReportsOKWhenAllCheckersPass(t *testing.T) {
	report := New(time.Second, stubChecker{name: "db"}, stubChecker{name: "contracts"}).Check(context.Background())

	if report.Status != StatusOK {
		t.Fatalf("status = %q, want ok", report.Status)
	}
	if len(report.Checks) != 2 {
		t.Fatalf("checks = %d, want 2", len(report.Checks))
	}
	for _, check := range report.Checks {
		if check.Status != StatusOK || check.Error != "" {
			t.Errorf("unexpected check result: %+v", check)
		}
	}
}

func TestCheckReportsFailureWithDetails(t *testing.T) {
	report := New(time.Second,
		stubChecker{name: "db"},
		stubChecker{name: "contracts", err: errors.New("boom")},
	).Check(context.Background())

	if report.Status != StatusFailed {
		t.Fatalf("status = %q, want failed", report.Status)
	}
	if report.Checks[0].Status != StatusOK {
		t.Errorf("db check should pass: %+v", report.Checks[0])
	}
	if report.Checks[1].Error != "boom" {
		t.Errorf("contracts error = %q", report.Checks[1].Error)
	}
}

func TestCheckWithNoCheckersIsOK(t *testing.T) {
	report := New(time.Second).Check(context.Background())
	if report.Status != StatusOK || len(report.Checks) != 0 {
		t.Fatalf("unexpected report: %+v", report)
	}
}
