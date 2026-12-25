// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package main

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

func TestHelpOutputsCommandsAndProjectLinks(t *testing.T) {
	for _, args := range [][]string{{"help"}, {"--help"}, {"-h"}} {
		var output bytes.Buffer
		if err := runWithOutput(args, &output); err != nil {
			t.Fatalf("runWithOutput(%v) error = %v", args, err)
		}
		text := output.String()
		for _, want := range []string{
			"Usage:",
			"neoflow [serve]",
			"neoflow migrate",
			"neoflow validate",
			"neoflow outbox",
			"Website: " + projectWebsite,
			"GitHub:  " + projectRepository,
		} {
			if !strings.Contains(text, want) {
				t.Errorf("help output for %v does not contain %q:\n%s", args, want, text)
			}
		}
	}
}

func TestUnknownCommandPointsToHelp(t *testing.T) {
	err := runWithOutput([]string{"unknown"}, io.Discard)
	if err == nil {
		t.Fatal("expected error for unknown command")
	}
	if !strings.Contains(err.Error(), `run "neoflow help" for usage`) {
		t.Fatalf("error = %q, want help hint", err.Error())
	}
}
