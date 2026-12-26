// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package contracts

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const taskSchemaID = "https://contracts.helpenx.com/schemas/task/task.schema.json"
const inventorySchemaID = "https://contracts.helpenx.com/schemas/execution/execution-inventory.schema.json"

func testContractsDir(t *testing.T) string {
	t.Helper()
	if dir := os.Getenv("NEOFLOW_CONTRACTS_DIR"); dir != "" {
		return dir
	}
	return ""
}

func testRegistry(t *testing.T) *Registry {
	t.Helper()
	profile := os.Getenv("NEOFLOW_CONTRACTS_PROFILE")
	if profile == "" {
		profile = "neoflow"
	}
	registry, err := LoadRegistryWithProfile(testContractsDir(t), profile)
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
	if registry.ContractVersion() != "0.4.0" {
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

func TestLoadEmbeddedRegistryUsesNeoFlowProfile(t *testing.T) {
	if !hasEmbeddedBundle() {
		t.Skip("embedded bundle is not generated; run go run ./cmd/contractsync")
	}
	registry, err := LoadRegistryWithProfile("", "neoflow")
	if err != nil {
		t.Fatalf("LoadRegistryWithProfile() error = %v", err)
	}
	if registry.Dir() != embeddedSource {
		t.Errorf("dir = %q, want %q", registry.Dir(), embeddedSource)
	}
	if registry.ContractVersion() != "0.4.0" {
		t.Errorf("contract version = %q, want 0.4.0", registry.ContractVersion())
	}
	if registry.SchemaCount() != 92 {
		t.Errorf("schema count = %d, want 92", registry.SchemaCount())
	}
}

func TestEmbeddedBundleMatchesExternalContracts(t *testing.T) {
	if !hasEmbeddedBundle() {
		t.Skip("embedded bundle is not generated; run go run ./cmd/contractsync")
	}
	dir := os.Getenv("NEOFLOW_CONTRACTS_DIR")
	if dir == "" {
		t.Skip("NEOFLOW_CONTRACTS_DIR is not set")
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("resolve external contracts dir: %v", err)
	}
	externalRoot := filepath.Dir(absDir)
	rootFS, err := fs.Sub(embeddedBundle, embeddedBundleRoot)
	if err != nil {
		t.Fatalf("open embedded bundle: %v", err)
	}
	checked := 0
	err = fs.WalkDir(rootFS, ".", func(p string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		if strings.HasPrefix(p, "profiles/") {
			if !strings.HasSuffix(p, ".profile.json") {
				return nil
			}
		} else if !strings.HasPrefix(p, "schemas/") || !strings.HasSuffix(p, ".schema.json") {
			return nil
		}
		embeddedBytes, err := fs.ReadFile(rootFS, p)
		if err != nil {
			return err
		}
		externalBytes, err := os.ReadFile(filepath.Join(externalRoot, filepath.FromSlash(p)))
		if err != nil {
			return fmt.Errorf("read external %s: %w", p, err)
		}
		if !bytes.Equal(normalizeLineEndings(embeddedBytes), normalizeLineEndings(externalBytes)) {
			return fmt.Errorf("embedded bundle differs from external contracts: %s", p)
		}
		checked++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked == 0 {
		t.Fatal("no embedded contract files checked")
	}
}

func normalizeLineEndings(data []byte) []byte {
	return bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
}
