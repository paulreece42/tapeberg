// S3/Glacier wire protocol for Tapeberg.
//
// Implements the subset of Amazon S3 that makes awscli and RGW's
// cloud tier work against a homelab tape archive:
//
//	ListBuckets, CreateBucket, HeadBucket, ListObjects (V1 + V2),
//	GetBucketLocation
//	PutObject, GetObject, HeadObject, RestoreObject, DeleteObject
//	Multipart upload (initiate/put-part/complete/abort/list-parts),
//	chunked (STREAMING-*) payloads, x-amz-meta-* user metadata
//
// Glacier semantics: after the worker archives an object its HEAD/GET
// report storage class GLACIER; GET returns 403 InvalidObjectState until
// RestoreObject (202 Accepted) has been drained by a worker pass; the
// restored copy is pinned for the requested days (x-amz-restore header).
//
// Auth: AWS Signature Version 4 (TAPEBERG_S3_KEY / TAPEBERG_S3_SECRET).
// With no keys configured the server runs in unsigned dev mode.
// Not implemented: presigned URLs, versioning, ACLs.
package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const s3XMLNS = "http://s3.amazonaws.com/doc/2006-03-01/"

// cmdS3Serve runs the S3 endpoint until interrupted.
func cmdS3Serve(cfg Config, listen string) error {
	if listen == "" {
		listen = cfg.S3Listen
	}
	if listen == "" {
		listen = ":7333"
	}
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	auth, err := NewAuthenticator(cfg, db)
	if err != nil {
		return err
	}
	s := &s3srv{cfg: cfg, db: db, auth: auth}
	if !auth.Enabled() {
		logf(slog.LevelWarn, "s3: WARNING — no users and no TAPEBERG_S3_KEY/SECRET; running in UNSIGNED dev mode")
	}
	if cfg.Billing {
		flushEvery := time.Duration(cfg.BillingFlushSeconds) * time.Second
		if flushEvery <= 0 {
			flushEvery = defaultBillingFlushSeconds * time.Second
		}
		s.usage = newUsageStore(db, flushEvery)
		s.usage.start()
		defer func() {
			if err := s.usage.Close(); err != nil {
				logf(slog.LevelError, "tapeberg s3: final usage flush failed: %v", err)
			}
		}()
		logf(slog.LevelInfo, "tapeberg s3: billing enabled (in-memory flush every %s)", flushEvery)
	} else {
		logf(slog.LevelInfo, "tapeberg s3: billing disabled (billing=false); usage counters are not recorded")
	}
	logf(slog.LevelInfo, "tapeberg s3: listening on %s (path-style, bucket-in-path, auth=%s)", listen, auth.Name())

	srv := &http.Server{Addr: listen, Handler: s}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-sigCh:
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			logf(slog.LevelWarn, "tapeberg s3: shutdown FAILED: %v", err)
		}
		err := <-errCh
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

type s3srv struct {
	cfg   Config
	db    *sql.DB
	auth  Authenticator
	usage *usageStore
}

// ---------------- SigV4 ----------------

type s3Auth struct {
	accessKey string
	date      string
	region    string
	service   string
	signed    []string
	signature string
}

func urlUnescape(s string) (string, error) {
	return url.QueryUnescape(s)
}

// ---------------- XML shapes ----------------

type s3ErrorBody struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Resource  string   `xml:"Resource"`
	RequestID string   `xml:"RequestId"`
}

type errS3T struct {
	code    string
	message string
	status  int
}

func (e *errS3T) Error() string { return e.code + ": " + e.message }

func errS3(code, msg string, status int) error {
	return &errS3T{code: code, message: msg, status: status}
}

func logS3Error(r *http.Request, err error) {
	status := http.StatusInternalServerError
	if se, ok := err.(*errS3T); ok {
		status = se.status
	}
	level := slog.LevelError
	if status < 500 {
		level = slog.LevelDebug
	}
	logf(level, "s3: %s %s: %v", r.Method, r.URL.Path, err)
}

func writeS3Error(w http.ResponseWriter, e error) {
	se, ok := e.(*errS3T)
	if !ok {
		se = &errS3T{code: "InternalError", message: e.Error(), status: http.StatusInternalServerError}
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(se.status)
	xml.NewEncoder(w).Encode(s3ErrorBody{
		Code: se.code, Message: se.message,
		Resource: "", RequestID: strconv.FormatInt(time.Now().UnixNano(), 10),
	})
}

type bucketXML struct {
	Name         string `xml:"Name"`
	CreationDate string `xml:"CreationDate"`
}

type listBucketsXML struct {
	XMLName xml.Name    `xml:"ListAllMyBucketsResult"`
	Xmlns   string      `xml:"xmlns,attr"`
	Owner   ownerXML    `xml:"Owner"`
	Buckets []bucketXML `xml:"Buckets>Bucket"`
}

type ownerXML struct {
	ID          string `xml:"ID"`
	DisplayName string `xml:"DisplayName"`
}

type objectXML struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
	StorageClass string `xml:"StorageClass"`
}

type listObjectsXML struct {
	XMLName               xml.Name          `xml:"ListBucketResult"`
	Xmlns                 string            `xml:"xmlns,attr"`
	Name                  string            `xml:"Name"`
	Prefix                string            `xml:"Prefix"`
	Delimiter             string            `xml:"Delimiter,omitempty"`
	Marker                string            `xml:"Marker,omitempty"`                // V1
	StartAfter            string            `xml:"StartAfter,omitempty"`            // V2
	ContinuationToken     string            `xml:"ContinuationToken,omitempty"`     // V2
	NextContinuationToken string            `xml:"NextContinuationToken,omitempty"` // V2
	NextMarker            string            `xml:"NextMarker,omitempty"`            // V1
	KeyCount              int               `xml:"KeyCount"`                        // V2
	MaxKeys               int               `xml:"MaxKeys"`
	IsTruncated           bool              `xml:"IsTruncated"`
	Contents              []objectXML       `xml:"Contents"`
	CommonPrefixes        []commonPrefixXML `xml:"CommonPrefixes"`
}

type restoreRequestXML struct {
	Days int `xml:"Days"`
}

// ---------------- handlers ----------------

type userCtxKey struct{}

// resolveUser verifies the request and returns the caller. When auth
// is disabled (unsigned dev mode) the caller is an omniscient
// "anonymous" admin — the single-user homelab bootstrap.
func (s *s3srv) resolveUser(r *http.Request) (AuthUser, error) {
	if !s.auth.Enabled() {
		return AuthUser{UserID: "anonymous", IsAdmin: true}, nil
	}
	u, err := s.verifySigV4(r)
	if err != nil {
		return u, err
	}
	return u, nil
}

func (s *s3srv) user(r *http.Request) AuthUser {
	if u, ok := r.Context().Value(userCtxKey{}).(AuthUser); ok {
		return u
	}
	return AuthUser{UserID: "anonymous", IsAdmin: true}
}

// canSee reports whether the caller may access an owned row (object or
// bucket). Owner 0 = system (CLI ingests, legacy rows): admin-only.
func canSee(u AuthUser, owner int64) bool {
	return u.IsAdmin || owner == u.ID
}

func (s *s3srv) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Accounting wraps the handler only when billing is enabled: the
	// disabled path keeps the original ResponseWriter and does no
	// per-request bookkeeping at all.
	var uw *usageResponseWriter
	accountUser := AuthUser{}
	accountBucket, accountKey := "", ""
	if s.usage != nil {
		uw = &usageResponseWriter{ResponseWriter: w, status: http.StatusOK}
		w = uw
		defer func() {
			s.accountRequest(r, accountUser, accountBucket, accountKey, uw)
		}()
	}

	u, err := s.resolveUser(r)
	if err != nil {
		logS3Error(r, err)
		writeS3Error(w, err)
		return
	}
	accountUser = u
	r = r.WithContext(context.WithValue(r.Context(), userCtxKey{}, u))
	// Split on the RAW path, decode ONLY the key (issue #65): S3 keys
	// are decoded values, so "a%2Fb.txt" and "a/b.txt" are the same
	// object, and a bucket/key split performed on the already-decoded
	// path would let an encoded slash change which bucket a request
	// addresses. EscapedPath preserves the client's exact escaping.
	path := strings.TrimPrefix(r.URL.EscapedPath(), "/")
	bucketRaw, keyRaw, _ := strings.Cut(path, "/")
	bucket, err := url.PathUnescape(bucketRaw)
	if err != nil {
		bucket = bucketRaw // tolerate non-canonical client escapes
	}
	key := ""
	if keyRaw != "" {
		if key, err = url.PathUnescape(keyRaw); err != nil {
			key = keyRaw
		}
	}
	accountBucket, accountKey = bucket, key
	if key != "" {
		if err := checkObjectKey(key); err != nil {
			logS3Error(r, err)
			writeS3Error(w, err)
			return
		}
	}

	switch {
	case bucket == "":
		err = s.serveRoot(w, r)
	case key == "":
		err = s.serveBucket(w, r, bucket)
	default:
		err = s.serveObject(w, r, bucket, key)
	}
	if err != nil {
		logS3Error(r, err)
		writeS3Error(w, err)
	}
}

func (s *s3srv) serveRoot(w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodGet {
		return errS3("MethodNotAllowed", "operation not supported", http.StatusMethodNotAllowed)
	}
	rows, err := listBucketsFor(s.db, s.user(r))
	if err != nil {
		return err
	}
	out := listBucketsXML{Xmlns: s3XMLNS, Owner: ownerXML{ID: s.user(r).UserID, DisplayName: s.user(r).FullName}}
	for _, b := range rows {
		out.Buckets = append(out.Buckets, bucketXML{Name: b.Name, CreationDate: b.Created.Format(time.RFC3339)})
	}
	w.Header().Set("Content-Type", "application/xml")
	return xml.NewEncoder(w).Encode(out)
}

func (s *s3srv) serveBucket(w http.ResponseWriter, r *http.Request, bucket string) error {
	switch r.Method {
	case http.MethodPut:
		// CreateBucket: the bucket binds to this server's tape pool —
		// pool = tape set, so the S3 namespace mirrors the pools — and
		// to the creating user (tenancy: non-admins see only their own).
		u := s.user(r)
		if owner, err := bucketOwner(s.db, bucket); err == nil && !canSee(u, owner) {
			return errS3("BucketAlreadyExists", "bucket exists and is not yours", http.StatusConflict)
		}
		if err := createBucketIfAbsent(s.db, bucket, s.cfg.Pool, u.ID, usagePrincipal(u)); err != nil {
			return err
		}
		w.Header().Set("Location", "/"+bucket)
		w.WriteHeader(http.StatusOK)
		return nil
	case http.MethodHead:
		owner, err := bucketOwner(s.db, bucket)
		if err != nil {
			return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
		}
		if !canSee(s.user(r), owner) {
			return errS3("NoSuchBucket", "bucket does not exist", http.StatusNotFound)
		}
		w.WriteHeader(http.StatusOK)
		return nil
	case http.MethodGet:
		if r.URL.Query().Has("location") {
			owner, err := bucketOwner(s.db, bucket)
			if err != nil || !canSee(s.user(r), owner) {
				return errS3("NoSuchBucket", "bucket does not exist", http.StatusNotFound)
			}
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<LocationConstraint xmlns=%q>us-east-1</LocationConstraint>`, s3XMLNS)
			return nil
		}
		owner, err := bucketOwner(s.db, bucket)
		if err != nil {
			return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
		}
		if !canSee(s.user(r), owner) {
			return errS3("NoSuchBucket", "bucket does not exist", http.StatusNotFound)
		}
		objs, truncated, err := s.listBucketEntries(bucket, r)
		if err != nil {
			return err
		}
		q := r.URL.Query()
		v2 := q.Get("list-type") == "2"
		maxKeys := 1000
		if mk := q.Get("max-keys"); mk != "" {
			if n, e := strconv.Atoi(mk); e == nil {
				if n < 0 {
					return errS3("InvalidArgument", "max-keys must not be negative", http.StatusBadRequest)
				}
				if n < 1000 {
					maxKeys = n
				}
			}
		}
		out := listObjectsXML{Xmlns: s3XMLNS, Name: bucket, Prefix: q.Get("prefix"),
			Delimiter: q.Get("delimiter"), MaxKeys: maxKeys}
		if maxKeys == 0 {
			objs = nil // spec: max-keys=0 → empty page, IsTruncated=false
		} else {
			out.IsTruncated = truncated
		}
		if v2 {
			out.StartAfter = q.Get("start-after")
			out.ContinuationToken = q.Get("continuation-token")
		} else {
			out.Marker = q.Get("marker")
		}
		if truncated && len(objs) > 0 {
			if v2 {
				out.NextContinuationToken = entryMarker(objs[len(objs)-1])
			} else {
				out.NextMarker = entryMarker(objs[len(objs)-1])
			}
		}
		for _, e := range objs {
			if e.common != "" {
				// rolled-up "directory" entry: rendered as CommonPrefix
				out.CommonPrefixes = append(out.CommonPrefixes, commonPrefixXML{Prefix: e.common})
				continue
			}
			o := e.obj
			sc := o.StorageClass
			if sc == "STANDARD" {
				sc = "" // STANDARD is the default; S3 omits it
			}
			out.Contents = append(out.Contents, objectXML{
				Key: o.Key, LastModified: o.CreatedAt.Format(time.RFC3339),
				ETag: `"` + o.etagOf() + `"`, Size: o.Size, StorageClass: sc,
			})
		}
		out.KeyCount = len(out.Contents) + len(out.CommonPrefixes)
		w.Header().Set("Content-Type", "application/xml")
		return xml.NewEncoder(w).Encode(out)
	default:
		return errS3("NotImplemented", "operation not supported (v0)", http.StatusNotImplemented)
	}
}

func (s *s3srv) serveObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		return s.initiateMultipart(w, r, bucket, key)
	case r.Method == http.MethodPut && q.Has("uploadId") && q.Has("partNumber"):
		return s.putPart(w, r, bucket, key)
	case r.Method == http.MethodGet && q.Has("uploadId"):
		return s.listUploadParts(w, r, bucket, key)
	case r.Method == http.MethodPost && q.Has("uploadId"):
		return s.completeMultipart(w, r, bucket, key)
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		return s.abortMultipart(w, r, bucket, key)
	case r.Method == http.MethodDelete && !q.Has("uploadId"):
		return s.deleteObject(w, r, bucket, key)
	case r.Method == http.MethodPut && !q.Has("tagging"):
		return s.putObject(w, r, bucket, key)
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		return s.getObject(w, r, bucket, key)
	case r.Method == http.MethodPost && q.Has("restore"):
		return s.restoreObject(w, r, bucket, key)
	default:
		return errS3("NotImplemented", "operation not supported (v0)", http.StatusNotImplemented)
	}
}

// notFoundOr maps a catalog lookup failure to S3's "doesn't exist"
// error — but only for genuine ErrNotFound. Anything else (catalog
// down, a constraint, a timeout) must surface as InternalError: the
// old blanket 404/204 made DeleteObject report success for nothing and
// served 404s for fully real objects during a blip (issue #35).
func notFoundOr(err error, code, msg string) error {
	if errors.Is(err, ErrNotFound) {
		return errS3(code, msg, http.StatusNotFound)
	}
	return errS3("InternalError", err.Error(), http.StatusInternalServerError)
}

// setObjectHeaders writes the common object metadata headers.
func setObjectHeaders(w http.ResponseWriter, obj *Object, st string, exp time.Time, found bool) {
	w.Header().Set("ETag", `"`+obj.etagOf()+`"`)
	w.Header().Set("Last-Modified", obj.CreatedAt.UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	if obj.StorageClass == "GLACIER" || obj.StorageClass == "DEEP_ARCHIVE" {
		w.Header().Set("x-amz-storage-class", obj.StorageClass)
	}
	// User metadata is stored with lower-case keys (issue #91); emit it
	// in a stable order so HEAD/GET round-trips are deterministic.
	metaKeys := make([]string, 0, len(obj.Metadata))
	for k := range obj.Metadata {
		metaKeys = append(metaKeys, k)
	}
	sort.Strings(metaKeys)
	for _, k := range metaKeys {
		w.Header().Set("x-amz-meta-"+k, obj.Metadata[k])
	}
	if found {
		switch st {
		case "restored":
			w.Header().Set("x-amz-restore",
				`ongoing-request="false", expiry-date="`+exp.UTC().Format(http.TimeFormat)+`"`)
		case "pending", "waiting_for_media", "restoring":
			w.Header().Set("x-amz-restore", `ongoing-request="true"`)
		}
	}
}

// ---- multipart uploads ----
// Parts stay parts on disk and tape (each part one atomic tape file);
// GET merges at the API layer by concatenating parts in order. Parts
// archive as they arrive, so a tar-pipe larger than the buffer disk
// streams to tape while the upload is still running.

// awsChunkedReader decodes the aws-chunked framing that awscli uses
// for streaming uploads (x-amz-content-sha256: STREAMING-AWS4-...):
// "<hex-size>[;chunk-signature=hex]\r\n<data>\r\n" repeated, "0...\r\n"
// to finish. Go's http server does not strip this application-layer
// encoding; without it every part would carry ~54 bytes of framing.
type awsChunkedReader struct {
	br        *bufio.Reader
	remaining int64
	done      bool
}

func newAwsChunkedReader(r io.Reader) *awsChunkedReader {
	return &awsChunkedReader{br: bufio.NewReader(r)}
}

func (c *awsChunkedReader) Read(p []byte) (int, error) {
	for c.remaining == 0 && !c.done {
		line, err := c.br.ReadString('\n')
		if err != nil {
			return 0, io.ErrUnexpectedEOF
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		sizeStr, _, _ := strings.Cut(line, ";")
		n, perr := strconv.ParseInt(sizeStr, 16, 64)
		if perr != nil {
			return 0, fmt.Errorf("bad aws-chunked size %q", line)
		}
		if n == 0 {
			c.done = true
			break
		}
		c.remaining = n
	}
	if c.done {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	if int64(len(p)) > c.remaining {
		p = p[:c.remaining]
	}
	n, err := c.br.Read(p)
	c.remaining -= int64(n)
	return n, err
}

// requestBody returns the decoded request body (aws-chunked framing
// stripped when the client streamed it).
func requestBody(r *http.Request) io.Reader {
	if strings.HasPrefix(r.Header.Get("x-amz-content-sha256"), "STREAMING") {
		return newAwsChunkedReader(r.Body)
	}
	return r.Body
}

type initiateMultipartResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	Xmlns    string   `xml:"xmlns,attr"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	UploadID string   `xml:"UploadId"`
}

type completePartXML struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeMultipartXML struct {
	XMLName xml.Name          `xml:"CompleteMultipartUpload"`
	Parts   []completePartXML `xml:"Part"`
}

type completeMultipartResult struct {
	XMLName  xml.Name `xml:"CompleteMultipartUploadResult"`
	Xmlns    string   `xml:"xmlns,attr"`
	Location string   `xml:"Location"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	ETag     string   `xml:"ETag"`
}

type listPartsResult struct {
	XMLName  xml.Name `xml:"ListPartsResult"`
	Xmlns    string   `xml:"xmlns,attr"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	UploadID string   `xml:"UploadId"`
	Parts    []struct {
		PartNumber   int    `xml:"PartNumber"`
		ETag         string `xml:"ETag"`
		Size         int64  `xml:"Size"`
		LastModified string `xml:"LastModified"`
	} `xml:"Part"`
}

// concatReadSeeker reads across an ordered list of cache objects as one
// virtual file — the multipart merge, including Range requests via
// http.ServeContent.
type readSeekCloserAt interface {
	io.Reader
	io.Seeker
	io.Closer
	ReadAt(p []byte, off int64) (int, error)
}

type readSeekCloserAtImpl struct {
	io.Reader
	io.Seeker
	io.Closer
	io.ReaderAt
}

type concatReadSeeker struct {
	parts []readSeekCloserAt
	sizes []int64
	pos   int64
}

func (c *concatReadSeeker) Close() {
	for _, f := range c.parts {
		closeLogged(f, "cache reader")
	}
	c.parts = nil
}

func (c *concatReadSeeker) total() int64 {
	var t int64
	for _, s := range c.sizes {
		t += s
	}
	return t
}

func (c *concatReadSeeker) Read(p []byte) (int, error) {
	if c.pos >= c.total() {
		if len(p) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	// Locate the part containing pos and read at the exact offset.
	// ReadAt keeps every part file positionless: the old per-file cursor
	// went stale after a backward seek (Seek repositioned only the target
	// part), and the next Read then continued a later part from mid-file
	// — bytes skipped, served with 200/206 (issue #41).
	var base int64
	for i, s := range c.sizes {
		if c.pos < base+s {
			n, err := c.parts[i].ReadAt(p, c.pos-base)
			c.pos += int64(n)
			if err != nil && err != io.EOF {
				return n, err
			}
			// ReadAt reports EOF whenever it hit this part's end, but
			// more parts may follow: EOF is only true at the very end.
			if n > 0 && c.pos < c.total() {
				err = nil
			}
			return n, err
		}
		base += s
	}
	return 0, io.EOF
}

func (c *concatReadSeeker) Seek(offset int64, whence int) (int64, error) {
	total := c.total()
	var target int64
	switch whence {
	case io.SeekStart:
		target = offset
	case io.SeekCurrent:
		target = c.pos + offset
	case io.SeekEnd:
		target = total + offset
	}
	if target < 0 {
		return 0, fmt.Errorf("negative seek")
	}
	c.pos = target
	return c.pos, nil
}
