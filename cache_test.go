package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNewCacheSelectsBackend(t *testing.T) {
	dir := t.TempDir()
	fc, err := newCache(Config{CacheKind: "file", BufferDir: dir})
	if err != nil {
		t.Fatalf("file backend: %v", err)
	}
	if _, ok := fc.(*fileCache); !ok {
		t.Fatalf("file backend has type %T", fc)
	}
	if fc.Workspace() != dir {
		t.Fatalf("file workspace = %q, want %q", fc.Workspace(), dir)
	}

	sc, err := newCache(Config{
		CacheKind:        "s3",
		CacheS3Endpoint:  "http://127.0.0.1:8000",
		CacheS3Bucket:    "tapeberg-cache",
		CacheS3Prefix:    "prod/cache",
		CacheS3Region:    "us-east-1",
		CacheS3Key:       "access",
		CacheS3Secret:    "secret",
		CacheS3PathStyle: true,
		BufferDir:        t.TempDir(),
	})
	if err != nil {
		t.Fatalf("s3 backend: %v", err)
	}
	s3c, ok := sc.(*s3Cache)
	if !ok {
		t.Fatalf("s3 backend has type %T", sc)
	}
	if s3c.bucket != "tapeberg-cache" || s3c.prefix != "prod/cache/" {
		t.Fatalf("s3 bucket/prefix = %q/%q", s3c.bucket, s3c.prefix)
	}
	if sc.Describe() != "s3://tapeberg-cache/prod/cache/" {
		t.Fatalf("s3 description = %q", sc.Describe())
	}
}

func TestParseS3Endpoint(t *testing.T) {
	cases := []struct {
		in     string
		host   string
		secure bool
	}{
		{"http://192.168.18.145:8000", "192.168.18.145:8000", false},
		{"https://s3.example.com", "s3.example.com", true},
		{"127.0.0.1:9000", "127.0.0.1:9000", false},
	}
	for _, tc := range cases {
		host, secure, err := parseS3Endpoint(tc.in)
		if err != nil {
			t.Fatalf("parseS3Endpoint(%q): %v", tc.in, err)
		}
		if host != tc.host || secure != tc.secure {
			t.Fatalf("parseS3Endpoint(%q) = %q,%v; want %q,%v", tc.in, host, secure, tc.host, tc.secure)
		}
	}
	if _, _, err := parseS3Endpoint("http://host/path"); err == nil {
		t.Fatal("endpoint with a path should be rejected")
	}
}

func TestFileCacheRoundTrip(t *testing.T) {
	root := t.TempDir()
	c, err := newCache(Config{CacheKind: "file", BufferDir: root})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	payload := []byte("pluggable cache payload\x00with binary")
	obj, err := c.Put(ctx, "obj-", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if obj.Size != int64(len(payload)) {
		t.Fatalf("size = %d, want %d", obj.Size, len(payload))
	}
	sh := sha256.Sum256(payload)
	mh := md5.Sum(payload)
	if obj.SHA256 != hex.EncodeToString(sh[:]) || obj.MD5 != hex.EncodeToString(mh[:]) {
		t.Fatalf("hashes = %s/%s", obj.SHA256, obj.MD5)
	}
	if !strings.HasPrefix(obj.Locator, filepath.Join(root, "obj-")) {
		t.Fatalf("locator = %q, want under %q", obj.Locator, root)
	}
	if _, err := os.Stat(obj.Locator); err != nil {
		t.Fatalf("locator is not a real file: %v", err)
	}

	rc, err := c.Get(ctx, obj.Locator)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Get bytes = %q, err=%v", got, err)
	}

	rs, err := c.OpenSeeker(ctx, obj.Locator)
	if err != nil {
		t.Fatalf("OpenSeeker: %v", err)
	}
	buf := make([]byte, 4)
	if _, err := rs.Read(buf); err != nil {
		t.Fatalf("seeker read: %v", err)
	}
	if _, err := rs.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("seek: %v", err)
	}
	all, err := io.ReadAll(rs)
	rs.Close()
	if err != nil || !bytes.Equal(all, payload) {
		t.Fatalf("seeker bytes = %q, err=%v", all, err)
	}

	info, err := c.Stat(ctx, obj.Locator)
	if err != nil || !info.Exists || info.Size != int64(len(payload)) {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	path, cleanup, err := c.LocalPath(ctx, obj.Locator)
	if err != nil || path != obj.Locator {
		t.Fatalf("LocalPath = %q, %v", path, err)
	}
	cleanup()

	if err := c.Delete(ctx, obj.Locator); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := c.Delete(ctx, obj.Locator); err != nil {
		t.Fatalf("second Delete must be idempotent: %v", err)
	}
	info, err = c.Stat(ctx, obj.Locator)
	if err != nil || info.Exists {
		t.Fatalf("Stat after delete = %+v, %v", info, err)
	}
}

func TestFileCacheCheckWritableAndUsage(t *testing.T) {
	c, err := newCache(Config{CacheKind: "file", BufferDir: t.TempDir(), BufferMaxPct: 0})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CheckWritable(); err != nil {
		t.Fatalf("CheckWritable: %v", err)
	}
	total, used, ok := c.Usage()
	if !ok || total <= 0 || used < 0 {
		t.Fatalf("Usage = %d, %d, %v", total, used, ok)
	}
}

func TestLoadConfigS3CacheUsesTempWorkspace(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_CHANGER", "manual")
	t.Setenv("TAPEBERG_CACHE", "s3")
	t.Setenv("TAPEBERG_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_CACHE_S3_BUCKET", "cache-bucket")
	t.Setenv("TAPEBERG_BUFFER", "")
	t.Setenv("TMPDIR", tmp)
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.CacheKind != "s3" {
		t.Fatalf("CacheKind = %q", cfg.CacheKind)
	}
	if cfg.BufferDir != filepath.Join(tmp, "tapeberg-cache") {
		t.Fatalf("BufferDir = %q", cfg.BufferDir)
	}
	if _, ok := cfg.CacheStore.(*s3Cache); !ok {
		t.Fatalf("CacheStore type = %T", cfg.CacheStore)
	}
}

func TestLoadConfigRejectsUnknownCache(t *testing.T) {
	t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_CHANGER", "manual")
	t.Setenv("TAPEBERG_CACHE", "redis")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	if _, err := LoadConfig(); err == nil {
		t.Fatal("unknown cache backend should fail")
	}
}
