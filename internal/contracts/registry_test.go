// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package contracts

import (
	"os"
	"path/filepath"
	"testing"
)

const taskSchemaID = "https://contracts.helpenx.com/schemas/task/task.schema.json"

func testContractsDir(t *testing.T) string {
	t.Helper()
	if dir := os.Getenv("NEOFLOW_CONTRACTS_DIR"); dir != "" {
		return dir
	}
	dir := filepath.Join("..", "..", "..", "helpenx-shared-contracts", "schemas")
	if _, err := os.Stat(dir); err != nil {
		t.Skipf("shared contracts not available at %s: %v", dir, err)
	}
	return dir
}

func TestLoadRegistryCompilesAllLocalSchemas(t *testing.T) {
	registry, err := LoadRegistry(testContractsDir(t))
	if err != nil {
		t.Fatalf("LoadRegistry() error = %v", err)
	}
	if registry.SchemaCount() == 0 {
		t.Fatal("expected at least one compiled schema")
	}
}

func TestValidateAcceptsContractExample(t *testing.T) {
	dir := testContractsDir(t)
	registry, err := LoadRegistry(dir)
	if err != nil {
		t.Fatalf("LoadRegistry() error = %v", err)
	}
	example := filepath.Join(dir, "..", "examples", "task", "task.json")
	if err := registry.ValidateJSONFile(taskSchemaID, example); err != nil {
		t.Fatalf("valid example rejected: %v", err)
	}
}

func TestValidateRejectsMissingRequiredField(t *testing.T) {
	dir := testContractsDir(t)
	registry, err := LoadRegistry(dir)
	if err != nil {
		t.Fatalf("LoadRegistry() error = %v", err)
	}
	example := filepath.Join(dir, "..", "examples", "task", "task.json")
	doc, err := decodeFile(example)
	if err != nil {
		t.Fatalf("decode example: %v", err)
	}
	delete(doc, "task_id")
	if err := registry.Validate(taskSchemaID, doc); err == nil {
		t.Fatal("expected validation error when task_id is missing")
	}
}

func TestValidateRejectsUnknownSchema(t *testing.T) {
	registry, err := LoadRegistry(testContractsDir(t))
	if err != nil {
		t.Fatalf("LoadRegistry() error = %v", err)
	}
	if err := registry.Validate("https://contracts.helpenx.com/schemas/unknown.schema.json", map[string]any{}); err == nil {
		t.Fatal("expected unknown schema error")
	}
}

func TestLoadRegistryRequiresSchemaFiles(t *testing.T) {
	if _, err := LoadRegistry(t.TempDir()); err == nil {
		t.Fatal("expected error for directory without schemas")
	}
}
