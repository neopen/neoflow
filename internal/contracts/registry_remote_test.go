// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package contracts

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const remoteTestSchemaID = "https://contracts.helpenx.com/schemas/test/remote.schema.json"

func testBundleFiles(t *testing.T, version string) map[string]string {
	t.Helper()
	schema := map[string]any{
		"$id":                  remoteTestSchemaID,
		"type":                 "object",
		"required":             []string{"task_id"},
		"properties":           map[string]any{"task_id": map[string]any{"type": "string"}},
		"additionalProperties": true,
	}
	schemaBytes, err := json.Marshal(schema)
	if err != nil {
		t.Fatalf("marshal schema: %v", err)
	}
	profile := map[string]any{
		"profile":          "neoflow",
		"contract_version": version,
		"schemas":          []string{"schemas/test/remote.schema.json"},
	}
	profileBytes, err := json.Marshal(profile)
	if err != nil {
		t.Fatalf("marshal profile: %v", err)
	}
	manifest := map[string]any{
		"name":         "helpenx-shared-contracts",
		"version":      version,
		"view":         "community",
		"commit":       "test",
		"profiles":     []string{"neoflow"},
		"schema_count": 1,
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	files := map[string]string{
		"LICENSE":                         "Apache-2.0\n",
		"README.md":                       "# test bundle\n",
		"profiles/neoflow.profile.json":   string(profileBytes),
		"schemas/test/remote.schema.json": string(schemaBytes),
		"publication-community.json":      string(manifestBytes),
	}
	var checksumLines []string
	for _, name := range []string{"README.md", "profiles/neoflow.profile.json", "schemas/test/remote.schema.json", "publication-community.json"} {
		sum := sha256.Sum256([]byte(files[name]))
		checksumLines = append(checksumLines, fmt.Sprintf("%s  %s", hex.EncodeToString(sum[:]), name))
	}
	files["SHA256SUMS"] = strings.Join(checksumLines, "\n") + "\n"
	return files
}

func testBundleArchive(t *testing.T, version string) []byte {
	t.Helper()
	files := testBundleFiles(t, version)
	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	prefix := fmt.Sprintf("helpenx-community-contracts-%s/", version)
	for name, content := range files {
		entry, err := writer.Create(prefix + name)
		if err != nil {
			t.Fatalf("create zip entry: %v", err)
		}
		if _, err := entry.Write([]byte(content)); err != nil {
			t.Fatalf("write zip entry: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	return buffer.Bytes()
}

func serveTestBundle(t *testing.T, version string, archive []byte, archiveSHA string) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/versions.json", func(writer http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"latest": version,
			"versions": []map[string]any{{
				"version":        version,
				"tag":            "v" + version,
				"archive":        fmt.Sprintf("/v%s/helpenx-community-contracts-%s.zip", version, version),
				"archive_sha256": archiveSHA,
			}},
		})
	})
	mux.HandleFunc(fmt.Sprintf("/v%s/helpenx-community-contracts-%s.zip", version, version), func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write(archive)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

func TestLoadRegistryFetchesFromSiteAndUsesCache(t *testing.T) {
	version := "0.4.0"
	archive := testBundleArchive(t, version)
	archiveSHA := sha256Hex(archive)
	server := serveTestBundle(t, version, archive, archiveSHA)
	cacheRoot := t.TempDir()
	options := LoadOptions{
		Profile:  "neoflow",
		BaseURL:  server.URL,
		Version:  version,
		CacheDir: cacheRoot,
	}

	first, err := loadRemoteCachedRegistry(options)
	if err != nil {
		t.Fatalf("loadRemoteCachedRegistry() error = %v", err)
	}
	if first.ContractVersion() != version || first.SchemaCount() != 1 {
		t.Fatalf("unexpected registry: version=%q schemas=%d", first.ContractVersion(), first.SchemaCount())
	}
	if err := first.Validate(remoteTestSchemaID, map[string]any{}); err == nil {
		t.Fatal("expected validation error for missing task_id")
	}
	if err := first.Validate(remoteTestSchemaID, map[string]any{"task_id": "task-1"}); err != nil {
		t.Fatalf("valid payload rejected: %v", err)
	}
	if !strings.HasPrefix(first.Dir(), "cache:") {
		t.Errorf("dir = %q, want cache source", first.Dir())
	}
	if _, err := os.Stat(filepath.Join(cacheRoot, "v"+version, cacheMarkerName)); err != nil {
		t.Fatalf("cache marker missing: %v", err)
	}

	server.Close()
	second, err := loadRemoteCachedRegistry(options)
	if err != nil {
		t.Fatalf("cached lookup failed after server shutdown: %v", err)
	}
	if second.SchemaCount() != first.SchemaCount() || second.ContractVersion() != first.ContractVersion() {
		t.Fatalf("cached registry mismatch: %+v", second)
	}
}

func TestLoadRegistryRejectsArchiveChecksumMismatch(t *testing.T) {
	version := "0.4.0"
	archive := testBundleArchive(t, version)
	server := serveTestBundle(t, version, archive, strings.Repeat("0", 64))
	_, err := loadRemoteCachedRegistry(LoadOptions{
		Profile:  "neoflow",
		BaseURL:  server.URL,
		Version:  version,
		CacheDir: t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("expected checksum mismatch error, got %v", err)
	}
}

func TestParseBundleArchiveRejectsCorruptedFile(t *testing.T) {
	version := "0.4.0"
	files := testBundleFiles(t, version)
	files["schemas/test/remote.schema.json"] += " "
	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	prefix := fmt.Sprintf("helpenx-community-contracts-%s/", version)
	for name, content := range files {
		entry, err := writer.Create(prefix + name)
		if err != nil {
			t.Fatalf("create zip entry: %v", err)
		}
		if _, err := entry.Write([]byte(content)); err != nil {
			t.Fatalf("write zip entry: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	if _, err := ParseBundleArchive(version, buffer.Bytes()); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("expected checksum mismatch error, got %v", err)
	}
}

func TestParseBundleArchiveRejectsUnsafePath(t *testing.T) {
	version := "0.4.0"
	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	entry, err := writer.Create(fmt.Sprintf("helpenx-community-contracts-%s/../evil.txt", version))
	if err != nil {
		t.Fatalf("create zip entry: %v", err)
	}
	if _, err := entry.Write([]byte("evil")); err != nil {
		t.Fatalf("write zip entry: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	if _, err := ParseBundleArchive(version, buffer.Bytes()); err == nil {
		t.Fatal("expected unsafe path error")
	}
}

func TestWriteBundlePreservesPlaceholder(t *testing.T) {
	version := "0.4.0"
	files := testBundleFiles(t, version)
	output := t.TempDir()
	if err := os.WriteFile(filepath.Join(output, "PLACEHOLDER.md"), []byte("placeholder"), 0o600); err != nil {
		t.Fatalf("write placeholder: %v", err)
	}
	if err := os.WriteFile(filepath.Join(output, "stale.txt"), []byte("stale"), 0o600); err != nil {
		t.Fatalf("write stale file: %v", err)
	}
	bundle := &Bundle{
		Version: version,
		Files:   make(map[string][]byte, len(files)),
	}
	for name, content := range files {
		bundle.Files[name] = []byte(content)
	}
	if err := WriteBundle(output, bundle, "PLACEHOLDER.md"); err != nil {
		t.Fatalf("WriteBundle() error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(output, "PLACEHOLDER.md")); err != nil {
		t.Fatalf("placeholder was not preserved: %v", err)
	}
	if _, err := os.Stat(filepath.Join(output, "stale.txt")); !os.IsNotExist(err) {
		t.Fatalf("stale file should be removed, stat error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(output, "schemas", "test", "remote.schema.json")); err != nil {
		t.Fatalf("bundle file missing: %v", err)
	}
}
