package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func loadCacheTestConfig(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"TAPEBERG_CACHE", "TAPEBERG_UPLOAD_BUFFER", "TAPEBERG_RESTORE_BUFFER",
		"TAPEBERG_UPLOAD_CACHE", "TAPEBERG_RESTORE_CACHE",
		"TAPEBERG_UPLOAD_BUFFER_MAX_PCT", "TAPEBERG_RESTORE_BUFFER_MAX_PCT",
		"TAPEBERG_CACHE_S3_ENDPOINT", "TAPEBERG_CACHE_S3_BUCKET",
		"TAPEBERG_CACHE_S3_PREFIX", "TAPEBERG_CACHE_S3_REGION",
		"TAPEBERG_CACHE_S3_KEY", "TAPEBERG_CACHE_S3_SECRET",
		"TAPEBERG_CACHE_S3_PATH_STYLE",
		"TAPEBERG_UPLOAD_CACHE_S3_ENDPOINT", "TAPEBERG_UPLOAD_CACHE_S3_BUCKET",
		"TAPEBERG_UPLOAD_CACHE_S3_PREFIX", "TAPEBERG_UPLOAD_CACHE_S3_REGION",
		"TAPEBERG_UPLOAD_CACHE_S3_KEY", "TAPEBERG_UPLOAD_CACHE_S3_SECRET",
		"TAPEBERG_UPLOAD_CACHE_S3_PATH_STYLE",
		"TAPEBERG_RESTORE_CACHE_S3_ENDPOINT", "TAPEBERG_RESTORE_CACHE_S3_BUCKET",
		"TAPEBERG_RESTORE_CACHE_S3_PREFIX", "TAPEBERG_RESTORE_CACHE_S3_REGION",
		"TAPEBERG_RESTORE_CACHE_S3_KEY", "TAPEBERG_RESTORE_CACHE_S3_SECRET",
		"TAPEBERG_RESTORE_CACHE_S3_PATH_STYLE",
		"TAPEBERG_UPLOAD_BACKPRESSURE",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("TAPEBERG_DB_URL", "postgres://127.0.0.1/tapeberg?connect_timeout=1")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
}

func TestLoadConfigDirectionalBuffers(t *testing.T) {
	loadCacheTestConfig(t)
	generic := t.TempDir()
	upload := t.TempDir()
	restore := t.TempDir()
	t.Setenv("TAPEBERG_BUFFER", generic)
	t.Setenv("TAPEBERG_UPLOAD_BUFFER", upload)
	t.Setenv("TAPEBERG_RESTORE_BUFFER", restore)

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := cfg.cache().Describe(); got != generic {
		t.Fatalf("generic cache = %q, want %q", got, generic)
	}
	if got := cfg.uploadCache().Describe(); got != upload {
		t.Fatalf("upload cache = %q, want %q", got, upload)
	}
	if got := cfg.restoreCache().Describe(); got != restore {
		t.Fatalf("restore cache = %q, want %q", got, restore)
	}
	if cfg.UploadBackpressure {
		t.Fatal("backpressure must default off")
	}
}

func TestLoadConfigDirectionalBackends(t *testing.T) {
	loadCacheTestConfig(t)
	generic := t.TempDir()
	upload := t.TempDir()
	restoreWorkspace := t.TempDir()
	t.Setenv("TAPEBERG_CACHE", "file")
	t.Setenv("TAPEBERG_BUFFER", generic)
	t.Setenv("TAPEBERG_UPLOAD_CACHE", "file")
	t.Setenv("TAPEBERG_UPLOAD_BUFFER", upload)
	t.Setenv("TAPEBERG_RESTORE_CACHE", "s3")
	t.Setenv("TAPEBERG_RESTORE_BUFFER", restoreWorkspace)
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_BUCKET", "restore-bucket")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_PREFIX", "restore-prefix")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_KEY", "restore-key")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_SECRET", "restore-secret")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.cache().Kind() != "file" || cfg.cache().Describe() != generic {
		t.Fatalf("generic cache = %s %q, want file %q", cfg.cache().Kind(), cfg.cache().Describe(), generic)
	}
	if cfg.uploadCache().Kind() != "file" || cfg.uploadCache().Describe() != upload {
		t.Fatalf("upload cache = %s %q, want file %q", cfg.uploadCache().Kind(), cfg.uploadCache().Describe(), upload)
	}
	if cfg.restoreCache().Kind() != "s3" {
		t.Fatalf("restore cache kind = %q, want s3", cfg.restoreCache().Kind())
	}
	if got := cfg.restoreCache().Describe(); got != "s3://restore-bucket/restore-prefix/" {
		t.Fatalf("restore cache = %q", got)
	}
	if got := cfg.restoreCache().Workspace(); got != restoreWorkspace {
		t.Fatalf("restore workspace = %q, want %q", got, restoreWorkspace)
	}
}

func TestLoadConfigDirectionalBackendsDefaultToGeneric(t *testing.T) {
	loadCacheTestConfig(t)
	generic := t.TempDir()
	t.Setenv("TAPEBERG_BUFFER", generic)

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := cfg.uploadCache().Describe(); got != generic {
		t.Fatalf("upload cache = %q, want generic %q", got, generic)
	}
	if got := cfg.restoreCache().Describe(); got != generic {
		t.Fatalf("restore cache = %q, want generic %q", got, generic)
	}
}

func TestLoadConfigRestoreS3UploadFallsBackToGenericFile(t *testing.T) {
	loadCacheTestConfig(t)
	generic := t.TempDir()
	t.Setenv("TAPEBERG_CACHE", "file")
	t.Setenv("TAPEBERG_BUFFER", generic)
	t.Setenv("TAPEBERG_RESTORE_CACHE", "s3")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_BUCKET", "restore-bucket")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := cfg.uploadCache().Kind(); got != "file" {
		t.Fatalf("upload cache kind = %q, want file", got)
	}
	if got := cfg.uploadCache().Describe(); got != generic {
		t.Fatalf("upload cache = %q, want generic %q", got, generic)
	}
	if got := cfg.restoreCache().Kind(); got != "s3" {
		t.Fatalf("restore cache kind = %q, want s3", got)
	}
}

func TestCacheForLocatorMixedBackends(t *testing.T) {
	generic := &fileCache{root: "/generic"}
	upload := &fileCache{root: "/nvme"}
	restore := &s3Cache{bucket: "restore-bucket", prefix: "restore/"}
	cfg := Config{CacheStore: generic, UploadCacheStore: upload, RestoreCacheStore: restore}

	if got := cfg.cacheForLocator("/nvme/obj-1"); got != upload {
		t.Fatalf("file locator cache = %T %q, want upload file cache", got, got.Describe())
	}
	if got := cfg.cacheForLocator("s3://restore-bucket/restore/obj-2"); got != restore {
		t.Fatalf("s3 locator cache = %T %q, want restore s3 cache", got, got.Describe())
	}

	// The reverse layout also routes by locator: S3 uploads and a local
	// restore directory.
	uploadS3 := &s3Cache{bucket: "upload-bucket", prefix: "up/"}
	restoreFile := &fileCache{root: "/hdd"}
	cfg = Config{CacheStore: uploadS3, UploadCacheStore: uploadS3, RestoreCacheStore: restoreFile}
	if got := cfg.cacheForLocator("s3://upload-bucket/up/obj-3"); got != uploadS3 {
		t.Fatalf("s3 locator cache = %T, want upload s3 cache", got)
	}
	if got := cfg.cacheForLocator("/hdd/restore-4"); got != restoreFile {
		t.Fatalf("file locator cache = %T, want restore file cache", got)
	}
}

func TestLoadConfigUploadFileOverridesGenericS3(t *testing.T) {
	loadCacheTestConfig(t)
	upload := t.TempDir()
	t.Setenv("TAPEBERG_CACHE", "s3")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_CACHE_S3_BUCKET", "generic-bucket")
	t.Setenv("TAPEBERG_CACHE_S3_PREFIX", "generic/")
	t.Setenv("TAPEBERG_CACHE_S3_KEY", "generic-key")
	t.Setenv("TAPEBERG_CACHE_S3_SECRET", "generic-secret")
	t.Setenv("TAPEBERG_UPLOAD_CACHE", "file")
	t.Setenv("TAPEBERG_UPLOAD_BUFFER", upload)

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := cfg.uploadCache().Kind(); got != "file" {
		t.Fatalf("upload cache kind = %q, want file", got)
	}
	if got := cfg.uploadCache().Describe(); got != upload {
		t.Fatalf("upload cache = %q, want %q", got, upload)
	}
	if got := cfg.restoreCache().Kind(); got != "s3" {
		t.Fatalf("restore cache kind = %q, want s3", got)
	}
	if got := cfg.restoreCache().Describe(); got != "s3://generic-bucket/generic/" {
		t.Fatalf("restore cache = %q", got)
	}
}

func TestLoadConfigDirectionalS3Workspaces(t *testing.T) {
	loadCacheTestConfig(t)
	t.Setenv("TAPEBERG_CACHE", "s3")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_CACHE_S3_BUCKET", "tapeberg-cache")
	t.Setenv("TAPEBERG_UPLOAD_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_RESTORE_BUFFER", t.TempDir())

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.uploadCache().Kind() != "s3" || cfg.restoreCache().Kind() != "s3" {
		t.Fatalf("directional overrides must keep the generic s3 backend, got %s/%s", cfg.uploadCache().Kind(), cfg.restoreCache().Kind())
	}
	if got := cfg.uploadCache().Workspace(); got != os.Getenv("TAPEBERG_UPLOAD_BUFFER") {
		t.Fatalf("upload workspace = %q", got)
	}
	if got := cfg.restoreCache().Workspace(); got != os.Getenv("TAPEBERG_RESTORE_BUFFER") {
		t.Fatalf("restore workspace = %q", got)
	}
}

func TestLoadConfigUploadBackpressure(t *testing.T) {
	loadCacheTestConfig(t)
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_UPLOAD_BACKPRESSURE", "true")
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !cfg.UploadBackpressure {
		t.Fatal("UploadBackpressure = false")
	}
	if _, ok := cfg.uploadCache().(*backpressureCache); !ok {
		t.Fatalf("upload cache type = %T, want *backpressureCache", cfg.uploadCache())
	}
	if _, ok := cfg.restoreCache().(*backpressureCache); ok {
		t.Fatal("restore cache must not apply upload backpressure")
	}
}

func TestBackpressureWaitsForWorkerToFreeSpace(t *testing.T) {
	old := statfsBuffer
	t.Cleanup(func() { statfsBuffer = old })
	calls := 0
	statfsBuffer = func(string) (uint64, uint64, error) {
		calls++
		if calls <= 2 {
			return 100, 5, nil // 95% full
		}
		return 100, 50, nil // 50% full
	}
	dir := t.TempDir()
	base := &fileCache{root: dir, workspace: dir, maxPct: 90}
	c := &backpressureCache{Cache: base, poll: time.Millisecond}
	st, err := c.Put(context.Background(), "obj-", strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if st.Size != 7 {
		t.Fatalf("size = %d", st.Size)
	}
	if calls < 4 { // two waits, one successful pre-check, fileCache's own check
		t.Fatalf("statfs calls = %d", calls)
	}
	b, err := os.ReadFile(st.Locator)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "payload" {
		t.Fatalf("content = %q", b)
	}
}

func TestBackpressureStopsWhenClientCancels(t *testing.T) {
	old := statfsBuffer
	t.Cleanup(func() { statfsBuffer = old })
	statfsBuffer = func(string) (uint64, uint64, error) { return 100, 0, nil }
	dir := t.TempDir()
	c := &backpressureCache{Cache: &fileCache{root: dir, workspace: dir, maxPct: 90}, poll: time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.Put(ctx, "obj-", strings.NewReader("payload"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("cancelled backpressure left files behind: %v", entries)
	}
}
