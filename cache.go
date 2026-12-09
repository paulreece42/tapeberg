package main

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// CacheObject is a fully written cache entry. Locator is the opaque value
// stored in objects.disk_path / object_parts.disk_path; it is a filesystem
// path for the file backend and an s3://bucket/key URI for the S3 backend.
type CacheObject struct {
	Locator string
	Size    int64
	SHA256  string
	MD5     string
}

// CacheInfo is the result of a cache Stat.
type CacheInfo struct {
	Exists bool
	Size   int64
}

// Cache is the pluggable storage backend for Tapeberg's staging/restore
// cache. Implementations must be safe for concurrent use by the S3 server.
type Cache interface {
	Kind() string
	Describe() string
	Put(ctx context.Context, hint string, r io.Reader) (CacheObject, error)
	Get(ctx context.Context, locator string) (io.ReadCloser, error)
	OpenSeeker(ctx context.Context, locator string) (io.ReadSeekCloser, error)
	Stat(ctx context.Context, locator string) (CacheInfo, error)
	Delete(ctx context.Context, locator string) error
	// LocalPath materializes locator as a local file for operations that
	// need a real path (EC/repack/catalog backup). The returned cleanup
	// removes any temporary copy; it is a no-op for the file backend.
	LocalPath(ctx context.Context, locator string) (path string, cleanup func(), err error)
	// Workspace is a local scratch directory for transient files.
	Workspace() string
	// CheckWritable applies the backend's upload ceiling. The S3 backend
	// has no local-disk ceiling.
	CheckWritable() error
	// Usage reports local capacity when meaningful. ok=false for backends
	// (like S3) that don't expose a useful byte ceiling.
	Usage() (total, used int64, ok bool)
}

// cache returns the configured backend, defaulting to the historical
// local-directory implementation for Config values built directly in
// tests or older call sites.
func (c Config) cache() Cache {
	if c.CacheStore != nil {
		return c.CacheStore
	}
	return &fileCache{root: c.BufferDir, workspace: c.BufferDir, maxPct: c.BufferMaxPct}
}

// uploadCache returns the cache used for staged uploads. UPLOAD_CACHE
// selects the backend (file or s3) and the UPLOAD_CACHE_* settings
// override their generic CACHE_* counterparts; unset values fall back to
// the generic cache.
func (c Config) uploadCache() Cache {
	var base Cache
	switch {
	case c.UploadCacheStore != nil:
		base = c.UploadCacheStore
	case c.CacheStore != nil:
		base = c.CacheStore
	default:
		root := c.BufferDir
		if c.UploadBufferDir != "" {
			root = c.UploadBufferDir
		}
		base = &fileCache{root: root, workspace: root, maxPct: c.BufferMaxPct}
	}
	if c.UploadBackpressure && base.Kind() == "file" {
		return &backpressureCache{Cache: base, poll: time.Second}
	}
	return base
}

// restoreCache returns the cache used for restored/pinned bytes.
// RESTORE_CACHE selects the backend and RESTORE_CACHE_* overrides the
// generic CACHE_* settings; unset values fall back to the generic cache.
func (c Config) restoreCache() Cache {
	if c.RestoreCacheStore != nil {
		return c.RestoreCacheStore
	}
	if c.CacheStore != nil {
		return c.CacheStore
	}
	root := c.BufferDir
	if c.RestoreBufferDir != "" {
		root = c.RestoreBufferDir
	}
	return &fileCache{root: root, workspace: root, maxPct: c.BufferMaxPct}
}

// withCachePrefix returns a Config whose cache settings are read from
// <PREFIX>_CACHE, <PREFIX>_BUFFER and <PREFIX>_CACHE_S3_* on top of c.
// This is how upload_cache/restore_cache independently override the
// generic cache backend and its S3 credentials.
func (c Config) withCachePrefix(prefix string) (Config, error) {
	p := "TAPEBERG_" + strings.ToUpper(strings.Trim(prefix, "_"))
	if p == "TAPEBERG_" {
		return c, nil
	}
	p += "_"
	c.CacheKind = envDefault(p+"CACHE", c.CacheKind)
	c.BufferDir = envDefault(p+"BUFFER", c.BufferDir)
	c.BufferMaxPct = envIntDefault(p+"BUFFER_MAX_PCT", c.BufferMaxPct)
	c.CacheS3Endpoint = envDefault(p+"CACHE_S3_ENDPOINT", c.CacheS3Endpoint)
	c.CacheS3Bucket = envDefault(p+"CACHE_S3_BUCKET", c.CacheS3Bucket)
	c.CacheS3Prefix = envDefault(p+"CACHE_S3_PREFIX", c.CacheS3Prefix)
	c.CacheS3Region = envDefault(p+"CACHE_S3_REGION", c.CacheS3Region)
	c.CacheS3Key = envDefault(p+"CACHE_S3_KEY", c.CacheS3Key)
	c.CacheS3Secret = envDefault(p+"CACHE_S3_SECRET", c.CacheS3Secret)
	pathStyle, err := envBool(p+"CACHE_S3_PATH_STYLE", c.CacheS3PathStyle)
	if err != nil {
		return c, err
	}
	c.CacheS3PathStyle = pathStyle
	return c, nil
}

// cacheForLocator returns the configured cache that can read/delete a
// locator. File locators are absolute paths and any file backend can
// open them; S3 locators name their bucket, so the matching directional
// backend must be used when upload and restore live in different
// buckets (or one is local and the other is S3).
func (c Config) cacheForLocator(locator string) Cache {
	if strings.HasPrefix(locator, "s3://") {
		bucket, _, err := parseS3Locator(locator)
		var fallback Cache
		for _, cand := range []Cache{c.restoreCache(), c.uploadCache(), c.cache()} {
			if cand == nil || cand.Kind() != "s3" {
				continue
			}
			if fallback == nil {
				fallback = cand
			}
			if s3, ok := cand.(*s3Cache); ok && err == nil && s3.bucket == bucket {
				return cand
			}
		}
		if fallback != nil {
			return fallback
		}
		return c.cache()
	}
	for _, cand := range []Cache{c.uploadCache(), c.restoreCache(), c.cache()} {
		if cand != nil && cand.Kind() == "file" {
			return cand
		}
	}
	return c.cache()
}

// backpressureCache wraps an upload cache so a full buffer waits for
// the worker to drain instead of failing the request immediately.
type backpressureCache struct {
	Cache
	poll time.Duration
}

func (c *backpressureCache) Put(ctx context.Context, hint string, r io.Reader) (CacheObject, error) {
	poll := c.poll
	if poll <= 0 {
		poll = time.Second
	}
	waited := false
	lastLog := time.Time{}
	for {
		err := c.CheckWritable()
		if err == nil {
			st, perr := c.Cache.Put(ctx, hint, r)
			if perr == nil || !errors.Is(perr, ErrBufferFull) {
				return st, perr
			}
			// A concurrent upload consumed the headroom between our
			// check and the inner Put's check; wait and retry. Put has
			// not consumed the body in that case.
			err = perr
		}
		if !errors.Is(err, ErrBufferFull) {
			return CacheObject{}, err
		}
		now := time.Now()
		if !waited {
			logf(slog.LevelInfo, "upload backpressure: buffer full; waiting for worker to drain (%v)", err)
			waited = true
			lastLog = now
		} else if now.Sub(lastLog) >= 30*time.Second {
			logf(slog.LevelInfo, "upload backpressure: still waiting for cache space (%v)", err)
			lastLog = now
		}
		t := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			if !t.Stop() {
				<-t.C
			}
			return CacheObject{}, ctx.Err()
		case <-t.C:
		}
	}
}

func newCache(c Config) (Cache, error) {
	switch strings.ToLower(strings.TrimSpace(c.CacheKind)) {
	case "", "file":
		return &fileCache{root: c.BufferDir, workspace: c.BufferDir, maxPct: c.BufferMaxPct}, nil
	case "s3":
		return newS3Cache(c)
	default:
		return nil, fmt.Errorf("unknown cache backend %q (have: file, s3)", c.CacheKind)
	}
}

// ---------------- local directory backend ----------------

type fileCache struct {
	root      string
	workspace string
	maxPct    int
}

func (c *fileCache) Kind() string     { return "file" }
func (c *fileCache) Describe() string { return c.root }
func (c *fileCache) Workspace() string {
	if c.workspace != "" {
		return c.workspace
	}
	return c.root
}

func (c *fileCache) CheckWritable() error {
	if c.root == "" {
		return fmt.Errorf("cache directory is not configured")
	}
	if err := os.MkdirAll(c.root, 0o755); err != nil {
		return err
	}
	return bufferFull(c.root, c.maxPct)
}

func (c *fileCache) Put(_ context.Context, hint string, r io.Reader) (CacheObject, error) {
	if err := c.CheckWritable(); err != nil {
		return CacheObject{}, err
	}
	if hint == "" {
		hint = "obj-"
	}
	out, err := os.CreateTemp(c.root, hint+"*")
	if err != nil {
		return CacheObject{}, err
	}
	path := out.Name()
	if err := out.Chmod(0o644); err != nil {
		out.Close()
		return CacheObject{}, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = removeScratchLogged(path, "failed cache write")
		}
	}()
	sh, mh := sha256.New(), md5.New()
	size, err := io.Copy(io.MultiWriter(out, sh, mh), r)
	if err != nil {
		out.Close()
		return CacheObject{}, err
	}
	if err := out.Close(); err != nil {
		return CacheObject{}, err
	}
	ok = true
	return CacheObject{
		Locator: path,
		Size:    size,
		SHA256:  hex.EncodeToString(sh.Sum(nil)),
		MD5:     hex.EncodeToString(mh.Sum(nil)),
	}, nil
}

func (c *fileCache) Get(_ context.Context, locator string) (io.ReadCloser, error) {
	return os.Open(locator)
}

func (c *fileCache) OpenSeeker(_ context.Context, locator string) (io.ReadSeekCloser, error) {
	return os.Open(locator)
}

func (c *fileCache) Stat(_ context.Context, locator string) (CacheInfo, error) {
	fi, err := os.Stat(locator)
	if err != nil {
		if os.IsNotExist(err) {
			return CacheInfo{}, nil
		}
		return CacheInfo{}, err
	}
	return CacheInfo{Exists: true, Size: fi.Size()}, nil
}

func (c *fileCache) Delete(_ context.Context, locator string) error {
	if locator == "" {
		return nil
	}
	if err := os.Remove(locator); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (c *fileCache) LocalPath(_ context.Context, locator string) (string, func(), error) {
	if locator == "" {
		return "", func() {}, fmt.Errorf("empty cache locator")
	}
	return locator, func() {}, nil
}

func (c *fileCache) Usage() (int64, int64, bool) {
	total, used, err := bufferUsage(c.root)
	if err != nil {
		return 0, 0, false
	}
	return total, used, true
}

// ---------------- S3-compatible backend ----------------

type s3Cache struct {
	client    *minio.Client
	bucket    string
	prefix    string
	region    string
	endpoint  string
	workspace string

	bucketMu sync.Mutex
	bucketOK bool
}

func newS3Cache(c Config) (Cache, error) {
	host, secure, err := parseS3Endpoint(c.CacheS3Endpoint)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(c.CacheS3Bucket) == "" {
		return nil, fmt.Errorf("TAPEBERG_CACHE_S3_BUCKET is required for cache=s3")
	}
	lookup := minio.BucketLookupAuto
	if c.CacheS3PathStyle {
		lookup = minio.BucketLookupPath
	}
	client, err := minio.New(host, &minio.Options{
		Creds:        credentials.NewStaticV4(c.CacheS3Key, c.CacheS3Secret, ""),
		Secure:       secure,
		Region:       c.CacheS3Region,
		BucketLookup: lookup,
		MaxRetries:   3,
	})
	if err != nil {
		return nil, err
	}
	prefix := strings.Trim(strings.TrimSpace(c.CacheS3Prefix), "/")
	if prefix != "" {
		prefix += "/"
	}
	workspace := c.BufferDir
	if workspace == "" {
		workspace = filepath.Join(os.TempDir(), "tapeberg-cache")
	}
	return &s3Cache{
		client:    client,
		bucket:    c.CacheS3Bucket,
		prefix:    prefix,
		region:    c.CacheS3Region,
		endpoint:  c.CacheS3Endpoint,
		workspace: workspace,
	}, nil
}

func parseS3Endpoint(raw string) (host string, secure bool, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false, fmt.Errorf("TAPEBERG_CACHE_S3_ENDPOINT is required for cache=s3")
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", false, fmt.Errorf("cache S3 endpoint: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", false, fmt.Errorf("cache S3 endpoint scheme must be http or https, got %q", u.Scheme)
	}
	if u.Host == "" {
		return "", false, fmt.Errorf("cache S3 endpoint has no host")
	}
	if u.Path != "" && u.Path != "/" {
		return "", false, fmt.Errorf("cache S3 endpoint must not include a path")
	}
	if u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return "", false, fmt.Errorf("cache S3 endpoint must be a bare scheme://host[:port]")
	}
	return u.Host, u.Scheme == "https", nil
}

func (c *s3Cache) Kind() string { return "s3" }
func (c *s3Cache) Describe() string {
	return "s3://" + c.bucket + "/" + c.prefix
}
func (c *s3Cache) Workspace() string { return c.workspace }

func (c *s3Cache) ensureBucket(ctx context.Context) error {
	c.bucketMu.Lock()
	defer c.bucketMu.Unlock()
	if c.bucketOK {
		return nil
	}
	ok, err := c.client.BucketExists(ctx, c.bucket)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cache bucket %q does not exist", c.bucket)
	}
	c.bucketOK = true
	return nil
}

func (c *s3Cache) CheckWritable() error {
	return c.ensureBucket(context.Background())
}

func (c *s3Cache) keyFor(hint string) string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	if hint == "" {
		hint = "obj-"
	}
	return c.prefix + hint + hex.EncodeToString(raw[:])
}

func s3Locator(bucket, key string) string {
	return (&url.URL{Scheme: "s3", Host: bucket, Path: "/" + key}).String()
}

func parseS3Locator(locator string) (bucket, key string, err error) {
	u, err := url.Parse(locator)
	if err != nil {
		return "", "", err
	}
	if u.Scheme != "s3" || u.Host == "" || strings.TrimPrefix(u.Path, "/") == "" {
		return "", "", fmt.Errorf("invalid S3 cache locator %q", locator)
	}
	return u.Host, strings.TrimPrefix(u.Path, "/"), nil
}

func (c *s3Cache) Put(ctx context.Context, hint string, r io.Reader) (CacheObject, error) {
	if err := c.ensureBucket(ctx); err != nil {
		return CacheObject{}, err
	}
	key := c.keyFor(hint)
	sh, mh := sha256.New(), md5.New()
	cw := &countWriter{}
	body := io.TeeReader(r, io.MultiWriter(sh, mh, cw))
	_, err := c.client.PutObject(ctx, c.bucket, key, body, -1, minio.PutObjectOptions{PartSize: 16 << 20})
	if err != nil {
		return CacheObject{}, err
	}
	return CacheObject{
		Locator: s3Locator(c.bucket, key),
		Size:    cw.n,
		SHA256:  hex.EncodeToString(sh.Sum(nil)),
		MD5:     hex.EncodeToString(mh.Sum(nil)),
	}, nil
}

type countWriter struct{ n int64 }

func (w *countWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return len(p), nil
}

func (c *s3Cache) Get(ctx context.Context, locator string) (io.ReadCloser, error) {
	bucket, key, err := parseS3Locator(locator)
	if err != nil {
		return nil, err
	}
	return c.client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
}

func (c *s3Cache) OpenSeeker(ctx context.Context, locator string) (io.ReadSeekCloser, error) {
	bucket, key, err := parseS3Locator(locator)
	if err != nil {
		return nil, err
	}
	return c.client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
}

func (c *s3Cache) Stat(ctx context.Context, locator string) (CacheInfo, error) {
	bucket, key, err := parseS3Locator(locator)
	if err != nil {
		return CacheInfo{}, err
	}
	info, err := c.client.StatObject(ctx, bucket, key, minio.StatObjectOptions{})
	if err != nil {
		if isS3NotFound(err) {
			return CacheInfo{}, nil
		}
		return CacheInfo{}, err
	}
	return CacheInfo{Exists: true, Size: info.Size}, nil
}

func (c *s3Cache) Delete(ctx context.Context, locator string) error {
	if locator == "" {
		return nil
	}
	bucket, key, err := parseS3Locator(locator)
	if err != nil {
		return err
	}
	if err := c.client.RemoveObject(ctx, bucket, key, minio.RemoveObjectOptions{}); err != nil {
		if isS3NotFound(err) {
			return nil
		}
		return err
	}
	return nil
}

func (c *s3Cache) LocalPath(ctx context.Context, locator string) (string, func(), error) {
	if err := os.MkdirAll(c.workspace, 0o755); err != nil {
		return "", func() {}, err
	}
	rc, err := c.Get(ctx, locator)
	if err != nil {
		return "", func() {}, err
	}
	defer rc.Close()
	f, err := os.CreateTemp(c.workspace, "s3-cache-*")
	if err != nil {
		return "", func() {}, err
	}
	path := f.Name()
	ok := false
	defer func() {
		if !ok {
			_ = removeScratchLogged(path, "failed S3 cache staging")
		}
	}()
	if _, err := io.Copy(f, rc); err != nil {
		f.Close()
		return "", func() {}, err
	}
	if err := f.Close(); err != nil {
		return "", func() {}, err
	}
	ok = true
	return path, func() { _ = removeScratchLogged(path, "S3 cache local copy") }, nil
}

func (c *s3Cache) Usage() (int64, int64, bool) { return 0, 0, false }

func isS3NotFound(err error) bool {
	if err == nil {
		return false
	}
	resp := minio.ToErrorResponse(err)
	return resp.Code == "NoSuchKey" || resp.Code == "NoSuchBucket" || resp.StatusCode == 404
}
