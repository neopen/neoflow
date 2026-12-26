// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package contracts 加载并校验 HelpenX Shared Contracts 的 JSON Schema。
package contracts

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed bundle
var embeddedBundle embed.FS

const (
	embeddedBundleRoot = "bundle"
	embeddedSource     = "embedded:helpenx-community-contracts"
	schemaRoot         = "schemas"
)

// Registry 保存按 $id 编译后的 Shared Contracts Schema，支持离线校验。
type Registry struct {
	dir             string
	profile         string
	contractVersion string
	schemas         map[string]*jsonschema.Schema
}

type contractProfile struct {
	Profile         string   `json:"profile"`
	ContractVersion string   `json:"contract_version"`
	Schemas         []string `json:"schemas"`
}

// LoadRegistry 递归加载目录下的 *.schema.json，并按各自 $id 注册后统一编译。
// 使用 $id 注册是为了让相对 $ref 在无网络环境下也能解析。
// dir 为空时加载二进制内嵌的契约；源码构建未生成内嵌契约时从版本化站点拉取并缓存。
func LoadRegistry(dir string) (*Registry, error) {
	return LoadRegistryWithProfile(dir, "")
}

// LoadRegistryWithProfile 只加载指定消费方画像列出的 Schema。
// dir 为空时加载内置契约；源码构建未生成内嵌契约时从版本化站点拉取并缓存。profile 为空时加载目录下全部 Schema。
func LoadRegistryWithProfile(dir, profile string) (*Registry, error) {
	return LoadRegistryWithOptions(LoadOptions{Dir: dir, Profile: profile})
}

// LoadRegistryWithOptions 按指定来源加载契约：显式目录 > 内嵌契约 > 版本化站点缓存。
func LoadRegistryWithOptions(opts LoadOptions) (*Registry, error) {
	if dir := strings.TrimSpace(opts.Dir); dir != "" {
		return loadRegistryFromDir(dir, opts.Profile)
	}
	if hasEmbeddedBundle() {
		rootFS, err := fs.Sub(embeddedBundle, embeddedBundleRoot)
		if err != nil {
			return nil, fmt.Errorf("open embedded contracts: %w", err)
		}
		return loadRegistry(rootFS, schemaRoot, opts.Profile, embeddedSource)
	}
	return loadRemoteCachedRegistry(opts)
}

func loadRegistryFromDir(dir, profile string) (*Registry, error) {
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("resolve contracts dir: %w", err)
	}
	info, err := os.Stat(absDir)
	if err != nil {
		return nil, fmt.Errorf("contracts dir %q: %w", absDir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("contracts dir %q is not a directory", absDir)
	}
	return loadRegistry(os.DirFS(filepath.Dir(absDir)), filepath.Base(absDir), profile, absDir)
}

func hasEmbeddedBundle() bool {
	found := false
	_ = fs.WalkDir(embeddedBundle, path.Join(embeddedBundleRoot, schemaRoot), func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".schema.json") {
			found = true
			return fs.SkipAll
		}
		return nil
	})
	return found
}

func loadRemoteCachedRegistry(opts LoadOptions) (*Registry, error) {
	baseURL := strings.TrimSpace(opts.BaseURL)
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	version := normalizeVersion(opts.Version)
	if version == "" {
		version = DefaultVersion
	}
	cacheDir := contractsCacheDir(opts.CacheDir, version)
	if registry, err := loadCachedRegistry(cacheDir, opts.Profile, version); err == nil {
		return registry, nil
	}

	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	bundle, err := FetchBundle(ctx, FetchOptions{
		BaseURL:    baseURL,
		Version:    version,
		HTTPClient: opts.HTTPClient,
	})
	if err != nil {
		return nil, fmt.Errorf("load contracts from %s (cache %s): %w", baseURL, cacheDir, err)
	}
	if err := storeCachedBundle(cacheDir, version, bundle); err != nil {
		return nil, err
	}
	registry, err := loadCachedRegistry(cacheDir, opts.Profile, version)
	if err != nil {
		return nil, err
	}
	return registry, nil
}

func contractsCacheDir(root, version string) string {
	root = strings.TrimSpace(root)
	if root == "" {
		if dir, err := os.UserCacheDir(); err == nil {
			root = filepath.Join(dir, "neoflow", "contracts")
		} else {
			root = filepath.Join(os.TempDir(), "neoflow-contracts")
		}
	}
	return filepath.Join(root, "v"+version)
}

func loadCachedRegistry(cacheDir, profile, version string) (*Registry, error) {
	markerBytes, err := os.ReadFile(filepath.Join(cacheDir, cacheMarkerName)) //nolint:gosec // Fixed cache marker name under the configured cache directory.
	if err != nil {
		return nil, err
	}
	var marker cacheMarker
	if err := json.Unmarshal(markerBytes, &marker); err != nil {
		return nil, fmt.Errorf("decode contracts cache marker: %w", err)
	}
	if normalizeVersion(marker.Version) != version {
		return nil, fmt.Errorf("contracts cache version %q does not match %q", marker.Version, version)
	}
	return loadRegistry(os.DirFS(cacheDir), schemaRoot, profile, "cache:"+cacheDir)
}

func storeCachedBundle(cacheDir, version string, bundle *Bundle) error {
	parent := filepath.Dir(cacheDir)
	if err := os.MkdirAll(parent, 0o750); err != nil {
		return fmt.Errorf("create contracts cache dir: %w", err)
	}
	tempDir, err := os.MkdirTemp(parent, ".v"+version+"-")
	if err != nil {
		return fmt.Errorf("create contracts cache temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tempDir) }()
	if err := writeBundleFiles(tempDir, bundle.Files); err != nil {
		return err
	}
	marker, err := json.Marshal(cacheMarker{
		Version:       version,
		ArchiveURL:    bundle.ArchiveURL,
		ArchiveSHA256: bundle.ArchiveSHA256,
	})
	if err != nil {
		return fmt.Errorf("encode contracts cache marker: %w", err)
	}
	if err := os.WriteFile(filepath.Join(tempDir, cacheMarkerName), append(marker, '\n'), 0o600); err != nil {
		return fmt.Errorf("write contracts cache marker: %w", err)
	}
	if err := os.RemoveAll(cacheDir); err != nil {
		return fmt.Errorf("replace contracts cache dir: %w", err)
	}
	if err := os.Rename(tempDir, cacheDir); err != nil {
		return fmt.Errorf("store contracts cache dir: %w", err)
	}
	return nil
}

func loadRegistry(rootFS fs.FS, schemaDir, profile, source string) (*Registry, error) {
	contractVersion := ""
	var files []string
	var err error
	if profile == "" {
		files, err = collectSchemaFiles(rootFS, schemaDir)
	} else {
		files, contractVersion, err = collectProfileSchemaFiles(rootFS, profile)
	}
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no *.schema.json found under %q", source)
	}

	compiler := jsonschema.NewCompiler()
	type pendingSchema struct {
		id   string
		file string
	}
	pending := make([]pendingSchema, 0, len(files))

	for _, file := range files {
		doc, err := decodeFSFile(rootFS, file)
		if err != nil {
			return nil, err
		}
		id, ok := doc["$id"].(string)
		if !ok || strings.TrimSpace(id) == "" {
			return nil, fmt.Errorf("%s: missing $id", file)
		}
		if err := compiler.AddResource(id, doc); err != nil {
			return nil, fmt.Errorf("register schema %s: %w", file, err)
		}
		pending = append(pending, pendingSchema{id: id, file: file})
	}

	schemas := make(map[string]*jsonschema.Schema, len(pending))
	for _, item := range pending {
		compiled, err := compiler.Compile(item.id)
		if err != nil {
			return nil, fmt.Errorf("compile schema %s: %w", item.file, err)
		}
		schemas[item.id] = compiled
	}

	return &Registry{
		dir:             source,
		profile:         profile,
		contractVersion: contractVersion,
		schemas:         schemas,
	}, nil
}

// Dir 返回加载的契约来源路径。
func (r *Registry) Dir() string { return r.dir }

// Profile 返回本次加载使用的消费方画像，未指定时为空。
func (r *Registry) Profile() string { return r.profile }

// ContractVersion 返回画像声明的契约版本，未指定画像时为空。
func (r *Registry) ContractVersion() string { return r.contractVersion }

// SchemaCount 返回已编译的 Schema 数量。
func (r *Registry) SchemaCount() int { return len(r.schemas) }

// Validate 使用指定 $id 的 Schema 校验实例。
func (r *Registry) Validate(schemaID string, instance any) error {
	schema, ok := r.schemas[schemaID]
	if !ok {
		return fmt.Errorf("unknown schema %q", schemaID)
	}
	if err := schema.Validate(instance); err != nil {
		return fmt.Errorf("schema %s: %w", schemaID, err)
	}
	return nil
}

// ValidateJSONFile 读取 JSON 文件并按指定 Schema 校验。
func (r *Registry) ValidateJSONFile(schemaID, path string) error {
	doc, err := decodeFile(path)
	if err != nil {
		return err
	}
	return r.Validate(schemaID, doc)
}

// RegistryChecker 把契约加载状态纳入就绪检查。
type RegistryChecker struct {
	registry *Registry
}

// NewRegistryChecker 包装 Schema 注册表为就绪检查项。
func NewRegistryChecker(registry *Registry) *RegistryChecker {
	return &RegistryChecker{registry: registry}
}

// Name 返回就绪检查项名称。
func (c *RegistryChecker) Name() string { return "contracts" }

// Check 确认至少加载了一个 Schema。
func (c *RegistryChecker) Check(_ context.Context) error {
	if c.registry.SchemaCount() == 0 {
		return fmt.Errorf("no contract schemas loaded")
	}
	return nil
}

func collectProfileSchemaFiles(rootFS fs.FS, name string) ([]string, string, error) {
	if name != path.Base(name) || name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return nil, "", fmt.Errorf("invalid contracts profile name %q", name)
	}

	profilePath := path.Join("profiles", name+".profile.json")
	data, err := fs.ReadFile(rootFS, profilePath)
	if err != nil {
		return nil, "", fmt.Errorf("read contracts profile %q: %w", name, err)
	}

	var profile contractProfile
	if err := json.Unmarshal(data, &profile); err != nil {
		return nil, "", fmt.Errorf("decode contracts profile %q: %w", name, err)
	}
	if profile.Profile != name {
		return nil, "", fmt.Errorf("contracts profile %q declares profile %q", name, profile.Profile)
	}
	if profile.ContractVersion == "" {
		return nil, "", fmt.Errorf("contracts profile %q has no contract_version", name)
	}
	if len(profile.Schemas) == 0 {
		return nil, "", fmt.Errorf("contracts profile %q lists no schemas", name)
	}

	prefix := schemaRoot + "/"
	files := make([]string, 0, len(profile.Schemas))
	seen := make(map[string]struct{}, len(profile.Schemas))
	for _, relative := range profile.Schemas {
		cleaned := path.Clean(relative)
		if !strings.HasPrefix(cleaned, prefix) || !strings.HasSuffix(cleaned, ".schema.json") {
			return nil, "", fmt.Errorf("contracts profile %q has invalid schema path %q", name, relative)
		}
		info, err := fs.Stat(rootFS, cleaned)
		if err != nil {
			return nil, "", fmt.Errorf("contracts profile %q: %w", name, err)
		}
		if !info.Mode().IsRegular() {
			return nil, "", fmt.Errorf("contracts profile %q path %q is not a file", name, relative)
		}
		if _, ok := seen[cleaned]; ok {
			return nil, "", fmt.Errorf("contracts profile %q lists %q more than once", name, relative)
		}
		seen[cleaned] = struct{}{}
		files = append(files, cleaned)
	}

	sort.Strings(files)
	return files, profile.ContractVersion, nil
}

func collectSchemaFiles(rootFS fs.FS, schemaDir string) ([]string, error) {
	var files []string
	err := fs.WalkDir(rootFS, schemaDir, func(filePath string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if strings.HasSuffix(entry.Name(), ".schema.json") {
			files = append(files, filePath)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk contracts dir: %w", err)
	}
	sort.Strings(files)
	return files, nil
}

func decodeFSFile(rootFS fs.FS, name string) (map[string]any, error) {
	file, err := rootFS.Open(name)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", name, err)
	}
	defer func() { _ = file.Close() }()
	return decodeJSON(file, name)
}

func decodeFile(path string) (map[string]any, error) {
	file, err := os.Open(path) //nolint:gosec // path comes from the operator-configured contracts directory
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer func() { _ = file.Close() }()
	return decodeJSON(file, path)
}

func decodeJSON(reader io.Reader, source string) (map[string]any, error) {
	doc, err := jsonschema.UnmarshalJSON(reader)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", source, err)
	}
	object, ok := doc.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%s: root value must be a JSON object", source)
	}
	return object, nil
}
