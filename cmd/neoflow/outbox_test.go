// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package main

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestParseOutboxIDs(t *testing.T) {
	ids, err := parseOutboxIDs(" evt-1, evt-2 ,evt-1 ")
	if err != nil {
		t.Fatalf("parseOutboxIDs() error = %v", err)
	}
	if !reflect.DeepEqual(ids, []string{"evt-1", "evt-2"}) {
		t.Fatalf("ids = %v", ids)
	}
	if ids, err := parseOutboxIDs("   "); err != nil || ids != nil {
		t.Fatalf("blank ids = %v, error = %v", ids, err)
	}
	if _, err := parseOutboxIDs("evt-1,,evt-2"); err == nil {
		t.Fatal("expected empty id error")
	}
}

func TestOutboxCommandValidation(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{name: "missing subcommand", args: nil, want: "outbox requires a subcommand"},
		{name: "unknown subcommand", args: []string{"drop"}, want: "unknown outbox subcommand"},
		{name: "replay without selection", args: []string{"replay"}, want: "requires --ids or --all"},
		{name: "replay mixed selection", args: []string{"replay", "--all", "--ids", "evt-1"}, want: "mutually exclusive"},
		{name: "invalid limit", args: []string{"list", "--limit", "0"}, want: "between 1 and"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout bytes.Buffer
			err := outboxCommand(&stdout, tc.args)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want contains %q", err, tc.want)
			}
		})
	}
}
