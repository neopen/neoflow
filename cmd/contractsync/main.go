// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// contractsync 从版本化契约站点拉取固定版本的 Shared Contracts 归档，并校验后写入本地目录。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/neopen/neoflow/internal/contracts"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "contractsync:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("contractsync", flag.ContinueOnError)
	flags.SetOutput(stdout)
	version := flags.String("version", contracts.DefaultVersion, "Shared Contracts version to fetch, e.g. 0.4.0")
	baseURL := flags.String("base-url", contracts.DefaultBaseURL, "versioned contracts site base URL")
	output := flags.String("output", "internal/contracts/bundle", "directory that receives the verified contracts bundle")
	archivePath := flags.String("archive", "", "optional local contracts archive zip; skips network fetch")
	ifMissing := flags.Bool("if-missing", false, "skip network fetch when output already contains the requested version")
	if err := flags.Parse(args); err != nil {
		return err
	}

	if *archivePath == "" && *ifMissing && bundleMatchesOutput(*output, *version) {
		if _, err := fmt.Fprintf(stdout, "Shared Contracts v%s already present -> %s\n", normalizeVersion(*version), *output); err != nil {
			return fmt.Errorf("write output: %w", err)
		}
		return nil
	}

	var (
		bundle *contracts.Bundle
		err    error
	)
	if *archivePath != "" {
		data, readErr := os.ReadFile(*archivePath)
		if readErr != nil {
			return fmt.Errorf("read contracts archive %q: %w", *archivePath, readErr)
		}
		bundle, err = contracts.ParseBundleArchive(*version, data)
	} else {
		bundle, err = contracts.FetchBundle(ctx, contracts.FetchOptions{
			BaseURL: *baseURL,
			Version: *version,
		})
	}
	if err != nil {
		return err
	}
	if err := contracts.WriteBundle(*output, bundle, "PLACEHOLDER.md"); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(
		stdout,
		"synced Shared Contracts v%s: %d files -> %s (sha256 %s)\n",
		bundle.Version,
		len(bundle.Files),
		*output,
		bundle.ArchiveSHA256,
	); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	return nil
}

func bundleMatchesOutput(output, version string) bool {
	want := normalizeVersion(version)
	data, err := os.ReadFile(filepath.Join(output, "publication-community.json")) //nolint:gosec // Fixed manifest name inside the configured output directory.
	if err != nil {
		return false
	}
	var manifest struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return false
	}
	if manifest.Version != want {
		return false
	}
	info, err := os.Stat(filepath.Join(output, "schemas"))
	return err == nil && info.IsDir()
}

func normalizeVersion(version string) string {
	return strings.TrimPrefix(strings.TrimSpace(version), "v")
}
