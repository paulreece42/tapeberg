// ConcatReadSeeker serves a multipart object as one logical byte
// stream: it opens every part through the cache and concatenates them
// in part order behind a single io.ReadSeeker.

package main

import (
	"context"
	"fmt"
	"io"
	"os"
)

func newConcatReadSeeker(paths []string) (*concatReadSeeker, error) {
	c := &concatReadSeeker{}
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			c.Close()
			return nil, err
		}
		fi, err := f.Stat()
		if err != nil {
			f.Close()
			c.Close()
			return nil, err
		}
		c.parts = append(c.parts, f)
		c.sizes = append(c.sizes, fi.Size())
	}
	return c, nil
}

// newConcatReadSeekerCache opens every locator through one cache. It is
// retained for callers/tests that already know the backend; mixed
// layouts should use newConcatReadSeekerCacheFor.
func newConcatReadSeekerCache(ctx context.Context, c Cache, locators []string) (*concatReadSeeker, error) {
	return newConcatReadSeekerCacheFor(ctx, func(string) Cache { return c }, locators)
}

// newConcatReadSeekerCacheFor opens each locator through the backend
// that owns it. Multipart objects can legitimately have parts in
// different caches after a mixed-backend restore (for example uploaded
// parts still on NVMe and restored parts in S3).
func newConcatReadSeekerCacheFor(ctx context.Context, cacheFor func(string) Cache, locators []string) (*concatReadSeeker, error) {
	out := &concatReadSeeker{}
	for _, loc := range locators {
		c := cacheFor(loc)
		info, err := c.Stat(ctx, loc)
		if err != nil {
			out.Close()
			return nil, err
		}
		if !info.Exists {
			out.Close()
			return nil, fmt.Errorf("cache object %s is missing", loc)
		}
		rs, err := c.OpenSeeker(ctx, loc)
		if err != nil {
			out.Close()
			return nil, err
		}
		ra, ok := rs.(io.ReaderAt)
		if !ok {
			rs.Close()
			out.Close()
			return nil, fmt.Errorf("cache backend %s does not support ReaderAt", c.Kind())
		}
		out.parts = append(out.parts, readSeekCloserAtImpl{Reader: rs, Seeker: rs, Closer: rs, ReaderAt: ra})
		out.sizes = append(out.sizes, info.Size)
	}
	return out, nil
}
