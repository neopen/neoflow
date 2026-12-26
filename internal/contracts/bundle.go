// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package contracts

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	// DefaultBaseURL 是版本化 Community 契约站点的默认地址。
	DefaultBaseURL = "https://contracts.helpenx.com"
	// DefaultVersion 是 NeoFlow 默认固定并内嵌的 Shared Contracts 版本。
	DefaultVersion = "0.4.0"

	archivePrefixFormat = "helpenx-community-contracts-%s/"
	versionsPath        = "/versions.json"
	cacheMarkerName     = ".neoflow-contracts.json"
	maxArchiveBytes     = 64 << 20
	maxBundleBytes      = 64 << 20
	maxArchiveFiles     = 2048
)

var contractVersionPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+$`)

// LoadOptions 控制 Shared Contracts 的加载来源。
type LoadOptions struct {
	Dir        string
	Profile    string
	BaseURL    string
	Version    string
	CacheDir   string
	Context    context.Context
	HTTPClient *http.Client
}

// FetchOptions 控制从版本化契约站点拉取归档。
type FetchOptions struct {
	BaseURL    string
	Version    string
	HTTPClient *http.Client
}

// Bundle 是经过校验的 Community 契约归档内容。
type Bundle struct {
	Version       string
	ArchiveURL    string
	ArchiveSHA256 string
	Files         map[string][]byte
}

type siteVersionsDocument struct {
	Latest   string        `json:"latest"`
	Versions []siteVersion `json:"versions"`
}

type siteVersion struct {
	Version       string `json:"version"`
	Archive       string `json:"archive"`
	ArchiveSHA256 string `json:"archive_sha256"`
}

type cacheMarker struct {
	Version       string `json:"version"`
	ArchiveURL    string `json:"archive_url,omitempty"`
	ArchiveSHA256 string `json:"archive_sha256"`
}

// FetchBundle 从版本化站点下载指定版本的契约归档，并校验归档与文件摘要。
func FetchBundle(ctx context.Context, opts FetchOptions) (*Bundle, error) {
	baseURL, version, client, err := normalizeFetchOptions(opts)
	if err != nil {
		return nil, err
	}

	versionsURL := baseURL + versionsPath
	raw, err := httpGet(ctx, client, versionsURL)
	if err != nil {
		return nil, fmt.Errorf("fetch contracts versions from %s: %w", versionsURL, err)
	}
	var document siteVersionsDocument
	if err := json.Unmarshal(raw, &document); err != nil {
		return nil, fmt.Errorf("decode contracts versions from %s: %w", versionsURL, err)
	}
	entry, ok := findSiteVersion(document, version)
	if !ok {
		return nil, fmt.Errorf("contracts version %s is not published at %s", version, baseURL)
	}
	expectedSHA := strings.ToLower(strings.TrimSpace(entry.ArchiveSHA256))
	if expectedSHA == "" {
		return nil, fmt.Errorf("contracts version %s at %s has no archive_sha256", version, baseURL)
	}
	archiveURL := strings.TrimSpace(entry.Archive)
	if archiveURL == "" {
		archiveURL = fmt.Sprintf("%s/v%s/helpenx-community-contracts-%s.zip", baseURL, version, version)
	} else {
		resolved, err := resolveArchiveURL(baseURL, archiveURL)
		if err != nil {
			return nil, err
		}
		archiveURL = resolved
	}

	archive, err := httpGet(ctx, client, archiveURL)
	if err != nil {
		return nil, fmt.Errorf("fetch contracts archive from %s: %w", archiveURL, err)
	}
	actualSHA := sha256Hex(archive)
	if actualSHA != expectedSHA {
		return nil, fmt.Errorf("contracts archive checksum mismatch for %s: got %s, want %s", archiveURL, actualSHA, expectedSHA)
	}

	bundle, err := ParseBundleArchive(version, archive)
	if err != nil {
		return nil, err
	}
	bundle.ArchiveURL = archiveURL
	bundle.ArchiveSHA256 = expectedSHA
	return bundle, nil
}

// ParseBundleArchive 解析并校验已下载的契约归档。
func ParseBundleArchive(version string, archive []byte) (*Bundle, error) {
	version = normalizeVersion(version)
	if !contractVersionPattern.MatchString(version) {
		return nil, fmt.Errorf("invalid contracts version %q", version)
	}
	if len(archive) == 0 {
		return nil, errors.New("contracts archive is empty")
	}
	if len(archive) > maxArchiveBytes {
		return nil, fmt.Errorf("contracts archive exceeds %d bytes", maxArchiveBytes)
	}

	reader, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		return nil, fmt.Errorf("open contracts archive: %w", err)
	}
	prefix := fmt.Sprintf(archivePrefixFormat, version)
	if len(reader.File) > maxArchiveFiles {
		return nil, fmt.Errorf("contracts archive contains too many files: %d", len(reader.File))
	}

	files := make(map[string][]byte, len(reader.File))
	var totalDeclared, totalRead uint64
	for _, entry := range reader.File {
		if entry.FileInfo().IsDir() {
			continue
		}
		if entry.UncompressedSize64 > maxBundleBytes || totalDeclared+entry.UncompressedSize64 > maxBundleBytes {
			return nil, fmt.Errorf("contracts archive expands beyond %d bytes", maxBundleBytes)
		}
		totalDeclared += entry.UncompressedSize64
		name := filepath.ToSlash(entry.Name)
		if !strings.HasPrefix(name, prefix) {
			return nil, fmt.Errorf("contracts archive entry outside prefix: %s", name)
		}
		relative := strings.TrimPrefix(name, prefix)
		if !allowedBundleFile(relative) {
			return nil, fmt.Errorf("contracts archive contains unexpected file: %s", name)
		}
		if _, err := safeRelativePath(relative); err != nil {
			return nil, err
		}
		if _, exists := files[relative]; exists {
			return nil, fmt.Errorf("contracts archive contains duplicate file: %s", name)
		}
		file, err := entry.Open()
		if err != nil {
			return nil, fmt.Errorf("open contracts archive entry %s: %w", name, err)
		}
		data, readErr := io.ReadAll(io.LimitReader(file, maxBundleBytes+1))
		closeErr := file.Close()
		if readErr != nil {
			return nil, fmt.Errorf("read contracts archive entry %s: %w", name, readErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("close contracts archive entry %s: %w", name, closeErr)
		}
		if len(data) > maxBundleBytes {
			return nil, fmt.Errorf("contracts archive entry %s exceeds %d bytes", name, maxBundleBytes)
		}
		totalRead += uint64(len(data))
		if totalRead > maxBundleBytes {
			return nil, fmt.Errorf("contracts archive expands beyond %d bytes", maxBundleBytes)
		}
		files[relative] = data
	}

	if err := verifyBundleFiles(version, files); err != nil {
		return nil, err
	}
	return &Bundle{
		Version:       version,
		ArchiveSHA256: sha256Hex(archive),
		Files:         files,
	}, nil
}

// WriteBundle 将契约文件写入目标目录；keep 中列出的顶层名称会保留（如占位文件）。
func WriteBundle(output string, bundle *Bundle, keep ...string) error {
	if bundle == nil || len(bundle.Files) == 0 {
		return errors.New("contracts bundle is empty")
	}
	absOutput, err := filepath.Abs(output)
	if err != nil {
		return fmt.Errorf("resolve contracts output: %w", err)
	}
	keepNames := make(map[string]struct{}, len(keep))
	for _, name := range keep {
		keepNames[name] = struct{}{}
	}
	if err := os.MkdirAll(absOutput, 0o750); err != nil {
		return fmt.Errorf("create contracts output: %w", err)
	}
	entries, err := os.ReadDir(absOutput)
	if err != nil {
		return fmt.Errorf("read contracts output: %w", err)
	}
	for _, entry := range entries {
		if _, preserved := keepNames[entry.Name()]; preserved {
			continue
		}
		if err := os.RemoveAll(filepath.Join(absOutput, entry.Name())); err != nil {
			return fmt.Errorf("clean contracts output %s: %w", entry.Name(), err)
		}
	}
	return writeBundleFiles(absOutput, bundle.Files)
}

func writeBundleFiles(target string, files map[string][]byte) error {
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		relative, err := safeRelativePath(name)
		if err != nil {
			return err
		}
		destination := filepath.Join(target, filepath.FromSlash(relative))
		if err := os.MkdirAll(filepath.Dir(destination), 0o750); err != nil {
			return fmt.Errorf("create contracts directory for %s: %w", name, err)
		}
		if err := os.WriteFile(destination, files[name], 0o600); err != nil {
			return fmt.Errorf("write contracts file %s: %w", name, err)
		}
	}
	return nil
}

func normalizeFetchOptions(opts FetchOptions) (string, string, *http.Client, error) {
	baseURL := strings.TrimSpace(opts.BaseURL)
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")
	parsed, err := url.Parse(baseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", "", nil, fmt.Errorf("invalid contracts base URL %q", opts.BaseURL)
	}
	version := normalizeVersion(opts.Version)
	if !contractVersionPattern.MatchString(version) {
		return "", "", nil, fmt.Errorf("invalid contracts version %q", opts.Version)
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	return baseURL, version, client, nil
}

func findSiteVersion(document siteVersionsDocument, version string) (siteVersion, bool) {
	for _, entry := range document.Versions {
		if normalizeVersion(entry.Version) == version {
			return entry, true
		}
	}
	return siteVersion{}, false
}

func resolveArchiveURL(baseURL, raw string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", fmt.Errorf("invalid contracts archive URL %q: %w", raw, err)
	}
	base, err := url.Parse(baseURL + "/")
	if err != nil {
		return "", fmt.Errorf("parse contracts base URL %q: %w", baseURL, err)
	}
	resolved := base.ResolveReference(parsed)
	if (resolved.Scheme != "http" && resolved.Scheme != "https") || resolved.Host == "" || resolved.User != nil {
		return "", fmt.Errorf("invalid contracts archive URL %q", raw)
	}
	if !strings.EqualFold(resolved.Host, base.Host) {
		return "", fmt.Errorf("contracts archive URL %q must stay on %s", raw, base.Host)
	}
	return resolved.String(), nil
}

func httpGet(ctx context.Context, client *http.Client, rawURL string) ([]byte, error) {
	const attempts = 3
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		data, retryable, err := httpGetOnce(ctx, client, rawURL)
		if err == nil {
			return data, nil
		}
		lastErr = err
		if !retryable || attempt == attempts {
			break
		}
		timer := time.NewTimer(time.Duration(attempt) * 500 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("fetch %s: %w", rawURL, ctx.Err())
		case <-timer.C:
		}
	}
	return nil, lastErr
}

func httpGetOnce(ctx context.Context, client *http.Client, rawURL string) ([]byte, bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, false, fmt.Errorf("build request: %w", err)
	}
	request.Header.Set("User-Agent", "neoflow-contracts-sync/1.0")
	response, err := client.Do(request) //nolint:gosec // URL is built from the configured contracts base URL.
	if err != nil {
		return nil, true, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		retryable := response.StatusCode >= http.StatusInternalServerError
		return nil, retryable, fmt.Errorf("unexpected status %s", response.Status)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxArchiveBytes+1))
	if err != nil {
		return nil, true, fmt.Errorf("read response: %w", err)
	}
	if len(data) > maxArchiveBytes {
		return nil, false, fmt.Errorf("response exceeds %d bytes", maxArchiveBytes)
	}
	return data, false, nil
}

func verifyBundleFiles(version string, files map[string][]byte) error {
	checksums, ok := files["SHA256SUMS"]
	if !ok {
		return errors.New("contracts archive is missing SHA256SUMS")
	}
	listed := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(string(checksums)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		digest, relative, found := strings.Cut(line, "  ")
		if !found {
			return fmt.Errorf("invalid SHA256SUMS line: %q", line)
		}
		if _, err := safeRelativePath(relative); err != nil {
			return err
		}
		listed[relative] = strings.ToLower(strings.TrimSpace(digest))
	}
	for relative, digest := range listed {
		data, ok := files[relative]
		if !ok {
			return fmt.Errorf("contracts archive is missing checksummed file %s", relative)
		}
		if actual := sha256Hex(data); actual != digest {
			return fmt.Errorf("contracts file checksum mismatch for %s: got %s, want %s", relative, actual, digest)
		}
	}

	manifestBytes, ok := files["publication-community.json"]
	if !ok {
		return errors.New("contracts archive is missing publication-community.json")
	}
	var manifest struct {
		Version string `json:"version"`
		View    string `json:"view"`
	}
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return fmt.Errorf("decode publication-community.json: %w", err)
	}
	if manifest.Version != version {
		return fmt.Errorf("contracts archive version %q does not match requested %q", manifest.Version, version)
	}
	if manifest.View != "community" {
		return fmt.Errorf("contracts archive view %q is not community", manifest.View)
	}
	if _, ok := files["LICENSE"]; !ok {
		return errors.New("contracts archive is missing LICENSE")
	}
	return nil
}

func allowedBundleFile(relative string) bool {
	cleaned, err := safeRelativePath(relative)
	if err != nil {
		return false
	}
	switch {
	case cleaned == "LICENSE", cleaned == "README.md", cleaned == "SHA256SUMS", cleaned == "publication-community.json":
		return true
	case strings.HasPrefix(cleaned, "profiles/"), strings.HasPrefix(cleaned, "schemas/"):
		return true
	default:
		return false
	}
}

func safeRelativePath(relative string) (string, error) {
	if relative == "" || strings.Contains(relative, "\\") || strings.HasPrefix(relative, "/") {
		return "", fmt.Errorf("unsafe contracts path %q", relative)
	}
	cleaned := path.Clean(relative)
	if cleaned != relative || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("unsafe contracts path %q", relative)
	}
	return cleaned, nil
}

func normalizeVersion(version string) string {
	return strings.TrimPrefix(strings.TrimSpace(version), "v")
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
