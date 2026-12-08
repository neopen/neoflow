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
const inventorySchemaID = "https://contracts.helpenx.com/schemas/execution/execution-inventory.schema.json"

func testContractsDir(t *testing.T) string {
	t.Helper()
	if dir := os.Getenv("NEOFLOW_CONTRACTS_DIR"); dir != "" {
		return dir
	}
	dir := filepath.Join("..", "..", "..", "helpenx-community-contracts", "schemas")
	if _, err := os.Stat(dir); err != nil {
		t.Skipf("community contracts not available at %s: %v", dir, err)
	}
	return dir
}

func testRegistry(t *testing.T) *Registry {
	t.Helper()
	registry, err := LoadRegistryWithProfile(testContractsDir(t), os.Getenv("NEOFLOW_CONTRACTS_PROFILE"))
	if err != nil {
		t.Fatalf("LoadRegistryWithProfile() error = %v", err)
	}
	return registry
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

func TestLoadRegistryUsesNeoFlowProfile(t *testing.T) {
	registry, err := LoadRegistryWithProfile(testContractsDir(t), "neoflow")
	if err != nil {
		t.Fatalf("LoadRegistryWithProfile() error = %v", err)
	}
	if registry.Profile() != "neoflow" {
		t.Errorf("profile = %q", registry.Profile())
	}
	if registry.ContractVersion() != "0.3.0" {
		t.Errorf("contract version = %q", registry.ContractVersion())
	}
	if registry.SchemaCount() != 92 {
		t.Errorf("schema count = %d, want 92", registry.SchemaCount())
	}
	if err := registry.Validate(taskSchemaID, map[string]any{}); err == nil {
		t.Fatal("expected validation error for empty task")
	}
	inventory := map[string]any{
		"inventory_id": "inventory-1", "worker_instance_id": "worker-instance-1",
		"reported_at": "2026-12-08T12:00:00Z",
		"executions": []any{map[string]any{
			"task_id": "task-1", "execution_id": "execution-1",
			"assignment_id": "assignment-1", "fencing_token": 1, "state": "RUNNING",
		}},
	}
	if err := registry.Validate(inventorySchemaID, inventory); err != nil {
		t.Fatalf("valid execution inventory rejected: %v", err)
	}
	if err := registry.Validate("https://contracts.helpenx.com/schemas/production/film-plan.schema.json", map[string]any{}); err == nil {
		t.Fatal("expected production schema to be excluded from the neoflow profile")
	}
}

func TestValidateAcceptsValidTask(t *testing.T) {
	registry := testRegistry(t)
	example := filepath.Join("testdata", "task.json")
	if err := registry.ValidateJSONFile(taskSchemaID, example); err != nil {
		t.Fatalf("valid example rejected: %v", err)
	}
}

func TestValidateRejectsMissingRequiredField(t *testing.T) {
	registry := testRegistry(t)
	example := filepath.Join("testdata", "task.json")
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
	registry := testRegistry(t)
	if err := registry.Validate("https://contracts.helpenx.com/schemas/unknown.schema.json", map[string]any{}); err == nil {
		t.Fatal("expected unknown schema error")
	}
}

func TestLoadRegistryRequiresSchemaFiles(t *testing.T) {
	if _, err := LoadRegistry(t.TempDir()); err == nil {
		t.Fatal("expected error for directory without schemas")
	}
}
