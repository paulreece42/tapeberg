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
		"TAPEBERG_CACHE_S3_ENDPOINT", "TAPEBERG_CACHE_S3_BUCKET",
		"TAPEBERG_CACHE_S3_PREFIX", "TAPEBERG_CACHE_S3_REGION",
		"TAPEBERG_CACHE_S3_KEY", "TAPEBERG_CACHE_S3_SECRET",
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

func TestLoadConfigDirectionalBuffersDefaultToGeneric(t *testing.T) {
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
