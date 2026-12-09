package main

// Minimal S3-compatible object server for the mixed-cache e2e test.
// It is intentionally test-only: path-style bucket/key, GET/HEAD/PUT/
// DELETE, byte ranges, and the multipart upload sequence minio-go uses
// for unknown-length streams. The production cache is still tested
// against a real S3 service by test/s3-cache-e2e.sh.

import (
	"bufio"
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type server struct {
	root   string
	bucket string
}

func (s *server) objectPath(key string) string {
	return filepath.Join(s.root, s.bucket, filepath.FromSlash(key))
}

// requestBody strips AWS chunked framing. minio-go uses it for
// unknown-length streaming uploads; real S3 removes it server-side.
func requestBody(r *http.Request) io.Reader {
	streaming := strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") ||
		strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") ||
		strings.Contains(strings.Join(r.TransferEncoding, ","), "aws-chunked")
	if !streaming {
		return r.Body
	}
	br := bufio.NewReader(r.Body)
	var out bytes.Buffer
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			break
		}
		sizeText := strings.TrimSpace(strings.SplitN(line, ";", 2)[0])
		n, err := strconv.ParseInt(sizeText, 16, 64)
		if err != nil || n == 0 {
			break
		}
		if _, err := io.CopyN(&out, br, n); err != nil {
			break
		}
		_, _ = br.ReadString('\n') // trailing CRLF
	}
	return &out
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.Trim(r.URL.Path, "/")
	parts := strings.SplitN(trimmed, "/", 2)
	bucket := parts[0]
	key := ""
	if len(parts) == 2 {
		key = parts[1]
	}
	if bucket != s.bucket {
		http.Error(w, "NoSuchBucket", http.StatusNotFound)
		return
	}
	if key == "" {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Error(w, "not implemented", http.StatusNotImplemented)
		return
	}
	q := r.URL.Query()
	_, uploads := q["uploads"]
	uploadID := q.Get("uploadId")
	switch {
	case r.Method == http.MethodPost && uploads:
		id := fmt.Sprintf("u-%d", os.Getpid())
		if err := os.MkdirAll(filepath.Join(s.root, ".uploads", id), 0o755); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, s.bucket, key, id)
	case r.Method == http.MethodPut && uploadID != "":
		n, _ := strconv.Atoi(q.Get("partNumber"))
		dir := filepath.Join(s.root, ".uploads", uploadID)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		f, err := os.Create(filepath.Join(dir, fmt.Sprintf("%06d", n)))
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		h := md5.New()
		_, err = io.Copy(io.MultiWriter(f, h), requestBody(r))
		f.Close()
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Header().Set("ETag", `"`+hex.EncodeToString(h.Sum(nil))+`"`)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && uploadID != "":
		dir := filepath.Join(s.root, ".uploads", uploadID)
		entries, _ := os.ReadDir(dir)
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		outPath := s.objectPath(key)
		if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		out, err := os.Create(outPath)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		h := md5.New()
		for _, e := range entries {
			b, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				out.Close()
				http.Error(w, err.Error(), 500)
				return
			}
			out.Write(b)
			h.Write(b)
		}
		out.Close()
		os.RemoveAll(dir)
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, `<CompleteMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><ETag>"%s"</ETag></CompleteMultipartUploadResult>`, s.bucket, key, hex.EncodeToString(h.Sum(nil)))
	case r.Method == http.MethodPut:
		path := s.objectPath(key)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		f, err := os.Create(path)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_, err = io.Copy(f, requestBody(r))
		f.Close()
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodHead:
		f, err := os.Open(s.objectPath(key))
		if err != nil {
			if os.IsNotExist(err) {
				http.Error(w, "NoSuchKey", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), 500)
			return
		}
		defer f.Close()
		fi, _ := f.Stat()
		w.Header().Set("Content-Length", strconv.FormatInt(fi.Size(), 10))
		w.Header().Set("Accept-Ranges", "bytes")
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet:
		f, err := os.Open(s.objectPath(key))
		if err != nil {
			if os.IsNotExist(err) {
				http.Error(w, "NoSuchKey", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), 500)
			return
		}
		defer f.Close()
		fi, _ := f.Stat()
		http.ServeContent(w, r, key, fi.ModTime(), f)
	case r.Method == http.MethodDelete:
		if err := os.Remove(s.objectPath(key)); err != nil && !os.IsNotExist(err) {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "not implemented", http.StatusNotImplemented)
	}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:3902", "listen address")
	root := flag.String("root", "", "storage root")
	bucket := flag.String("bucket", "restore-bucket", "bucket name")
	flag.Parse()
	if *root == "" {
		fmt.Fprintln(os.Stderr, "-root required")
		os.Exit(2)
	}
	if err := os.MkdirAll(filepath.Join(*root, *bucket), 0o755); err != nil {
		panic(err)
	}
	fmt.Println("fake s3 listening", *addr)
	if err := http.ListenAndServe(*addr, &server{root: *root, bucket: *bucket}); err != nil {
		panic(err)
	}
}
