package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"testing"
)

func TestS3CacheIntegration(t *testing.T) {
	endpoint := os.Getenv("TAPEBERG_TEST_CACHE_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TAPEBERG_TEST_CACHE_S3_* to run the S3 cache integration test")
	}
	bucket := os.Getenv("TAPEBERG_TEST_CACHE_S3_BUCKET")
	key := os.Getenv("TAPEBERG_TEST_CACHE_S3_KEY")
	secret := os.Getenv("TAPEBERG_TEST_CACHE_S3_SECRET")
	region := os.Getenv("TAPEBERG_TEST_CACHE_S3_REGION")
	if region == "" {
		region = "us-east-1"
	}
	prefix := os.Getenv("TAPEBERG_TEST_CACHE_S3_PREFIX")
	if prefix == "" {
		var b [4]byte
		_, _ = rand.Read(b[:])
		prefix = fmt.Sprintf("tapeberg-go-test-%x", b)
	}
	c, err := newCache(Config{
		CacheKind:        "s3",
		CacheS3Endpoint:  endpoint,
		CacheS3Bucket:    bucket,
		CacheS3Prefix:    prefix,
		CacheS3Region:    region,
		CacheS3Key:       key,
		CacheS3Secret:    secret,
		CacheS3PathStyle: true,
		BufferDir:        t.TempDir(),
	})
	if err != nil {
		t.Fatalf("newCache: %v", err)
	}
	ctx := context.Background()
	if err := c.CheckWritable(); err != nil {
		t.Fatalf("CheckWritable: %v", err)
	}

	small := []byte("s3 cache integration payload\x00with binary")
	obj, err := c.Put(ctx, "obj-", bytes.NewReader(small))
	if err != nil {
		t.Fatalf("Put small: %v", err)
	}
	defer c.Delete(context.Background(), obj.Locator)
	if obj.Size != int64(len(small)) {
		t.Fatalf("small size = %d, want %d", obj.Size, len(small))
	}
	info, err := c.Stat(ctx, obj.Locator)
	if err != nil || !info.Exists || info.Size != int64(len(small)) {
		t.Fatalf("Stat small = %+v, %v", info, err)
	}
	rc, err := c.Get(ctx, obj.Locator)
	if err != nil {
		t.Fatalf("Get small: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil || !bytes.Equal(got, small) {
		t.Fatalf("Get small bytes = %q, %v", got, err)
	}

	rs, err := c.OpenSeeker(ctx, obj.Locator)
	if err != nil {
		t.Fatalf("OpenSeeker: %v", err)
	}
	if _, err := rs.Seek(4, io.SeekStart); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	part := make([]byte, 5)
	if _, err := io.ReadFull(rs, part); err != nil {
		t.Fatalf("seek read: %v", err)
	}
	if !bytes.Equal(part, small[4:9]) {
		t.Fatalf("seek bytes = %q, want %q", part, small[4:9])
	}
	ra, ok := rs.(io.ReaderAt)
	if !ok {
		t.Fatal("S3 seeker does not implement ReaderAt")
	}
	at := make([]byte, 4)
	if _, err := ra.ReadAt(at, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if !bytes.Equal(at, small[:4]) {
		t.Fatalf("ReadAt bytes = %q, want %q", at, small[:4])
	}
	rs.Close()

	// Exercise the streaming multipart path used for larger objects.
	large := make([]byte, 20<<20)
	_, _ = rand.Read(large)
	largeObj, err := c.Put(ctx, "obj-large-", bytes.NewReader(large))
	if err != nil {
		t.Fatalf("Put large: %v", err)
	}
	defer c.Delete(context.Background(), largeObj.Locator)
	if largeObj.Size != int64(len(large)) {
		t.Fatalf("large size = %d, want %d", largeObj.Size, len(large))
	}
	lrc, err := c.Get(ctx, largeObj.Locator)
	if err != nil {
		t.Fatalf("Get large: %v", err)
	}
	gotLarge, err := io.ReadAll(lrc)
	lrc.Close()
	if err != nil || !bytes.Equal(gotLarge, large) {
		t.Fatalf("large round trip mismatch: err=%v len=%d", err, len(gotLarge))
	}
	if err := c.Delete(ctx, obj.Locator); err != nil {
		t.Fatalf("Delete small: %v", err)
	}
	info, err = c.Stat(ctx, obj.Locator)
	if err != nil || info.Exists {
		t.Fatalf("Stat after delete = %+v, %v", info, err)
	}
}
