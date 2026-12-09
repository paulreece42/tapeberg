// S3/Glacier wire protocol for Tapeberg (work in progress).
//
// Implements the subset of Amazon S3 that makes awscli work against a
// homelab tape archive:
//
//	ListBuckets, CreateBucket, HeadBucket, ListObjectsV2, GetBucketLocation
//	PutObject, GetObject, HeadObject, RestoreObject
//
// Glacier semantics: after the worker archives an object its HEAD/GET
// report storage class GLACIER; GET returns 403 InvalidObjectState until
// RestoreObject (202 Accepted) has been drained by a worker pass; the
// restored copy is pinned for the requested days (x-amz-restore header).
//
// Auth: AWS Signature Version 4 (TAPEBERG_S3_KEY / TAPEBERG_S3_SECRET).
// With no keys configured the server runs in unsigned dev mode.
// Not implemented: multipart upload, presigned URLs, versioning, ACLs,
// DeleteObject, chunked (STREAMING-*) payloads.
package main

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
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

// parseSigV4 parses the SigV4 Authorization header. Clients differ in
// spacing: awscli writes "Credential=..., SignedHeaders=..." (comma +
// space) while s3cmd packs it into one whitespace-free token — so split
// on commas and trim, never on whitespace.
func parseSigV4(h string) (*s3Auth, bool) {
	if !strings.HasPrefix(h, "AWS4-HMAC-SHA256 ") {
		return nil, false
	}
	fields := make(map[string]string)
	for _, part := range strings.Split(strings.TrimPrefix(h, "AWS4-HMAC-SHA256 "), ",") {
		if k, v, ok := strings.Cut(strings.TrimSpace(part), "="); ok {
			fields[strings.TrimSpace(k)] = v
		}
	}
	cred := strings.Split(fields["Credential"], "/")
	if len(cred) != 5 || fields["SignedHeaders"] == "" || fields["Signature"] == "" {
		return nil, false
	}
	return &s3Auth{
		accessKey: cred[0], date: cred[1], region: cred[2], service: cred[3],
		signed:    strings.Split(fields["SignedHeaders"], ";"),
		signature: fields["Signature"],
	}, true
}

func hmacSHA256(key []byte, s string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(s))
	return h.Sum(nil)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// awsURIEncode implements the S3 flavor of RFC 3986 percent-encoding.
func awsURIEncode(s string, isPath bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9',
			c == '-', c == '.', c == '_', c == '~':
			b.WriteByte(c)
		case isPath && c == '/':
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// canonicalQuery rebuilds the query string per SigV4 rules.
func canonicalQuery(raw string) string {
	if raw == "" {
		return ""
	}
	type kv struct{ k, v string }
	var pairs []kv
	for _, p := range strings.Split(raw, "&") {
		k, v, _ := strings.Cut(p, "=")
		dk, e1 := urlUnescape(k)
		dv, e2 := urlUnescape(v)
		if e1 != nil {
			dk = k
		}
		if e2 != nil {
			dv = v
		}
		pairs = append(pairs, kv{awsURIEncode(dk, false), awsURIEncode(dv, false)})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	parts := make([]string, len(pairs))
	for i, p := range pairs {
		parts[i] = p.k + "=" + p.v
	}
	return strings.Join(parts, "&")
}

func urlUnescape(s string) (string, error) {
	return url.QueryUnescape(s)
}

// canonicalRequest assembles the SigV4 canonical request from a live
// http.Request. Payload integrity is taken from the client-declared
// x-amz-content-sha256 (standard practice for streamed bodies).
func canonicalRequest(r *http.Request) (string, string) {
	payloadHash := r.Header.Get("x-amz-content-sha256")
	if payloadHash == "" {
		payloadHash = "UNSIGNED-PAYLOAD"
	}
	headers := map[string]string{"host": r.Host}
	for name, vals := range r.Header {
		lower := strings.ToLower(name)
		// request line forms arrive as "X-Amz-Date"; map canonical names
		headers[lower] = strings.Join(vals, ",")
	}
	signed := make([]string, 0, len(headers))
	for h := range headers {
		signed = append(signed, h)
	}
	sort.Strings(signed)
	var ch strings.Builder
	for _, h := range signed {
		v := strings.TrimSpace(headers[h])
		v = strings.Join(strings.Fields(v), " ")
		ch.WriteString(h)
		ch.WriteString(":")
		ch.WriteString(v)
		ch.WriteString("\n")
	}
	signedList := strings.Join(signed, ";")
	return strings.Join([]string{
		r.Method,
		// The canonical URI is the RAW WIRE path exactly as the client
		// sent it (issue #65): re-encoding the decoded path mangles the
		// signature whenever a client's escaping differs from ours, and
		// "a%2Fb" decoded to "a/b" made the signature cover a path the
		// client never signed.
		r.URL.EscapedPath(),
		canonicalQuery(r.URL.RawQuery),
		ch.String(),
		signedList,
		payloadHash,
	}, "\n"), payloadHash
}

// verifySigV4 checks the Authorization header against the configured
// authenticator (builtin DB users by default; the resolved user's
// secret signs the request). Auth is pluggable: LDAP and AD will
// implement the same interface.
func (s *s3srv) verifySigV4(r *http.Request) (AuthUser, error) {
	if !s.auth.Enabled() {
		return AuthUser{UserID: "anonymous", IsAdmin: true}, nil // unsigned dev mode
	}
	auth, ok := parseSigV4(r.Header.Get("Authorization"))
	if !ok {
		return AuthUser{}, errS3("AccessDenied", "missing AWS SigV4 Authorization header", http.StatusForbidden)
	}
	secret, user, aerr := s.auth.LookupSecret(auth.accessKey)
	if errors.Is(aerr, ErrUnknownAccessKey) {
		return AuthUser{}, errS3("InvalidAccessKeyId", "unknown access key", http.StatusForbidden)
	}
	if aerr != nil {
		return AuthUser{}, aerr
	}
	if user.Suspended {
		return AuthUser{}, errS3("AccessDenied", "user "+user.UserID+" is suspended", http.StatusForbidden)
	}
	if auth.service != "s3" {
		return AuthUser{}, errS3("AccessDenied", "credential scope is not for s3", http.StatusForbidden)
	}
	// Rebuild the canonical request using the client's signed-headers list.
	headers := map[string]string{"host": r.Host}
	for name, vals := range r.Header {
		headers[strings.ToLower(name)] = strings.Join(vals, ",")
	}
	payloadHash := r.Header.Get("x-amz-content-sha256")
	if payloadHash == "" {
		payloadHash = "UNSIGNED-PAYLOAD"
	}
	signed := append([]string(nil), auth.signed...)
	sort.Strings(signed)
	var ch strings.Builder
	for _, h := range signed {
		v := strings.TrimSpace(headers[h])
		v = strings.Join(strings.Fields(v), " ")
		ch.WriteString(h + ":" + v + "\n")
	}
	cr := strings.Join([]string{
		r.Method,
		// Raw wire path, same reason as the SigV4 builder (issue #65).
		r.URL.EscapedPath(),
		canonicalQuery(r.URL.RawQuery),
		ch.String(),
		strings.Join(signed, ";"),
		payloadHash,
	}, "\n")
	scope := strings.Join([]string{auth.date, auth.region, auth.service, "aws4_request"}, "/")
	sts := "AWS4-HMAC-SHA256\n" + r.Header.Get("x-amz-date") + "\n" + scope + "\n" + sha256Hex([]byte(cr))
	kDate := hmacSHA256([]byte("AWS4"+secret), auth.date)
	kRegion := hmacSHA256(kDate, auth.region)
	kService := hmacSHA256(kRegion, auth.service)
	kSigning := hmacSHA256(kService, "aws4_request")
	want := hex.EncodeToString(hmacSHA256(kSigning, sts))
	if subtle.ConstantTimeCompare([]byte(want), []byte(auth.signature)) != 1 {
		logf(slog.LevelDebug, "SIGV4 MISMATCH\n--- canonical request ---\n%s\n--- string to sign ---\n%s\n--- got %s want %s", cr, sts, auth.signature, want)
		return AuthUser{}, errS3("SignatureDoesNotMatch", "signature mismatch", http.StatusForbidden)
	}
	return user, nil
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

// commonPrefixXML renders a ListObjectsV1/V2 CommonPrefixes entry: the
// "directories" S3 fakes by rolling up everything under a delimiter
// (issue #64).
// listBucketEntries decodes the ListBucket query params (marker /
// start-after / continuation-token / delimiter, with list-type=2
// semantics when set) and returns one page of entries plus the
// truncated flag (issue #64).
func (s *s3srv) listBucketEntries(bucket string, r *http.Request) ([]listEntry, bool, error) {
	q := r.URL.Query()
	marker := q.Get("marker")
	if q.Get("list-type") == "2" {
		if t := q.Get("continuation-token"); t != "" {
			marker = t
		} else if sa := q.Get("start-after"); sa != "" {
			marker = "k:" + sa // start-after is strictly-after, first page only
		}
	}
	mk := 1000
	if v := q.Get("max-keys"); v != "" {
		if n, e := strconv.Atoi(v); e == nil && n >= 0 && n < 1000 {
			mk = n
		}
	}
	objs, err := listAllOrdered(s.db, bucket, q.Get("prefix"), s.user(r))
	if err != nil {
		return nil, false, err
	}
	page, truncated := paginateAndRollup(objs, q.Get("prefix"), marker, q.Get("delimiter"), mk)
	return page, truncated, nil
}

type commonPrefixXML struct {
	Prefix string `xml:"Prefix"`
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

func (s *s3srv) putObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	u := s.user(r)
	owner, err := bucketOwner(s.db, bucket)
	if err != nil {
		return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
	}
	if !canSee(u, owner) {
		return errS3("NoSuchBucket", "bucket does not exist", http.StatusNotFound)
	}
	cloudTier := isCloudTierRequest(r.Header)
	if cloudTier {
		// A cloud-tier retry may re-PUT a completed key, but not while a
		// multipart attempt for the same logical key is still open.
		active, err := activeUploadByKey(s.db, bucket, key)
		if err != nil {
			return err
		}
		if active {
			return errS3("OperationAborted", "another upload of this key is already in progress (v0 has no overwrite)", http.StatusConflict)
		}
	} else {
		// Fail fast when the key is taken (issue #59): say 409 on the
		// request HEADERS, before ingesting one body byte, instead of
		// buffering the whole object only to reject it at the end. A client
		// that retries 5x (s3cmd does) otherwise pays the full transfer
		// again per attempt. The post-ingest check below stays as the race
		// fallback; a hidden object still falls through to it. A LIVE
		// PLACEHOLDER (abandoned upload) is reported distinctly (issue #63):
		// it used to be invisible here too, so the key limbo'd for the TTL
		// sweep's duration.
		if prev, err := getAnyObjectIn(s.db, bucket, key); err == nil {
			if prev.UploadID != "" {
				return errS3("OperationAborted", "key is in a failed upload's limbo state — delete the key to clear the stranded upload, or wait for the TTL sweep (v0 has no overwrite)", http.StatusConflict)
			}
			return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	// The bucket's bound pool decides which tape set archives this object.
	pool, err := bucketPool(s.db, bucket)
	if err != nil {
		return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
	}
	meta := userMetadataFromHeader(r.Header)
	if cloudTier {
		// Idempotent re-PUT: only an identical object is accepted. The
		// body is staged so we can compare size and sha256; different
		// bytes keep the v0 no-overwrite 409.
		existing, err := getObjectIn(s.db, bucket, key)
		if err == nil {
			if !canSee(u, existing.OwnerID) {
				return errS3("AccessDenied", "access denied", http.StatusForbidden)
			}
			return s.putCloudTierExisting(w, r, existing)
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	return s.putNewObject(w, r, bucket, key, pool, u.ID, usagePrincipal(u), meta)
}

// putNewObject stages a new object and records it. Shared by the normal
// PUT path and cloud-tier PUTs whose key is not yet present.
func (s *s3srv) putNewObject(w http.ResponseWriter, r *http.Request, bucket, key, pool string, owner int64, ownerUID string, meta map[string]string) error {
	st, err := stageStreamCtx(r.Context(), s.cfg, requestBody(r))
	if err != nil {
		return stageErr(err)
	}
	obj, err := recordStagedObject(s.db, bucket, key, pool, owner, ownerUID, meta, st)
	if err != nil {
		_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), st.locator, "PUT catalog rollback")
		if strings.Contains(err.Error(), "already exists") {
			return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
		}
		return err
	}
	noteUsageBytesReceived(w, st.size)
	w.Header().Set("ETag", `"`+obj.etagOf()+`"`)
	w.WriteHeader(http.StatusOK)
	return nil
}

// putCloudTierExisting handles a cloud-tier re-PUT over a completed
// object. Identical bytes succeed with the existing ETag; different
// bytes are rejected without touching the stored object.
func (s *s3srv) putCloudTierExisting(w http.ResponseWriter, r *http.Request, existing *Object) error {
	if r.ContentLength >= 0 && existing.Size != r.ContentLength {
		return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
	}
	st, err := stageStreamCtx(r.Context(), s.cfg, requestBody(r))
	if err != nil {
		return stageErr(err)
	}
	if existing.Size == st.size && strings.EqualFold(existing.SHA256, st.sha256) {
		_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), st.locator, "identical cloud-tier re-PUT")
		noteUsageBytesReceived(w, st.size)
		w.Header().Set("ETag", `"`+existing.etagOf()+`"`)
		w.WriteHeader(http.StatusOK)
		return nil
	}
	_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), st.locator, "conflicting cloud-tier re-PUT")
	return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
}

func stageErr(err error) error {
	if errors.Is(err, ErrBufferFull) {
		// 507 on the headers, before the body drains (issue #66): a 5xx
		// makes s3cmd/rclone back off and retry on their own until the
		// worker drains the buffer.
		return errS3("InsufficientStorage", err.Error(), http.StatusInsufficientStorage)
	}
	return err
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

// userMetadataFromHeader extracts S3 user metadata (x-amz-meta-*) from
// a request. Keys are lower-cased so the same metadata compares equal
// regardless of HTTP canonicalization; repeated headers are joined with
// commas, matching HTTP/S3 semantics.
func userMetadataFromHeader(h http.Header) map[string]string {
	var md map[string]string
	for k, vals := range h {
		lk := strings.ToLower(k)
		if !strings.HasPrefix(lk, "x-amz-meta-") {
			continue
		}
		name := strings.TrimPrefix(lk, "x-amz-meta-")
		if name == "" {
			continue
		}
		if md == nil {
			md = make(map[string]string)
		}
		md[name] = strings.Join(vals, ",")
	}
	return md
}

// isCloudTierRequest reports whether a request came from RGW's cloud
// transition path. RGW marks these requests with x-rgw-cloud and the
// rgwx-source-* metadata set; only those requests get idempotent
// overwrite semantics (issue #92). Normal client PUTs keep v0's
// no-overwrite behavior.
func isCloudTierRequest(h http.Header) bool {
	if strings.EqualFold(h.Get("x-rgw-cloud"), "true") {
		return true
	}
	md := userMetadataFromHeader(h)
	return md["rgwx-source-key"] != "" || md["rgwx-source"] == "rgw"
}

// cloudTierUploadKey is the temporary object key used while a
// cloud-tier multipart upload is in flight. It keeps the live-key
// unique index free for the completed object until the new upload
// proves it is the same bytes; the caller's logical key is stored in
// objects.upload_key.
func cloudTierUploadKey(uploadID string) string {
	return "\x01tapeberg-upload:" + uploadID
}

func (s *s3srv) getObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	obj, err := getObjectIn(s.db, bucket, key)
	if err != nil {
		return notFoundOr(err, "NoSuchKey", "key does not exist")
	}
	// Tenancy: only the owner or an admin reads an object.
	if !canSee(s.user(r), obj.OwnerID) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	// Multipart: merge at the API layer — the parts concatenate in
	// order (Range requests included, via the concat seek reader).
	if mp, err := isMultipart(s.db, obj.ID); err != nil {
		return err
	} else if mp {
		return s.getMultipart(w, r, obj, key)
	}
	if obj.DiskPath == "" {
		if obj.StorageClass == "GLACIER" || obj.StorageClass == "DEEP_ARCHIVE" {
			if r.Method == http.MethodHead {
				// HEAD is metadata-only and always succeeds (S3 clients
				// discover the storage class this way); GET is refused.
				st, exp, found, err := activeRetrieve(s.db, obj.ID)
				if err != nil {
					return err
				}
				setObjectHeaders(w, obj, st, exp, found)
				// net/http does not add Content-Length to a body-less HEAD;
				// RGW reads this for restore/size accounting. The multipart
				// GLACIER HEAD path below sets it the same way.
				w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
				w.WriteHeader(http.StatusOK)
				return nil
			}
			return errS3("InvalidObjectState",
				"The operation is not valid for the object's storage class ("+obj.StorageClass+") — run restore-object first",
				http.StatusForbidden)
		}
		return errS3("InternalError", "object has no readable copy", http.StatusInternalServerError)
	}
	st, exp, found, err := activeRetrieve(s.db, obj.ID)
	if err != nil {
		return err
	}
	f, err := s.cfg.cacheForLocator(obj.DiskPath).OpenSeeker(r.Context(), obj.DiskPath)
	if err != nil {
		return err
	}
	defer f.Close()
	setObjectHeaders(w, obj, st, exp, found)
	// ServeContent handles Content-Length, ranges, and HEAD no-body.
	http.ServeContent(w, r, key, obj.CreatedAt, f)
	return nil
}

// getMultipart serves a multipart object: HEAD with metadata, GET by
// concatenating the materialized part files (the merge lives in the
// concat reader; the parts themselves never coalesce on disk/tape).
func (s *s3srv) getMultipart(w http.ResponseWriter, r *http.Request, obj *Object, key string) error {
	parts, err := listParts(s.db, obj.ID)
	if err != nil {
		return err
	}
	paths := make([]string, 0, len(parts))
	for _, p := range parts {
		if p.DiskPath == "" {
			paths = nil
			break
		}
		paths = append(paths, p.DiskPath)
	}
	if paths == nil {
		if obj.StorageClass == "GLACIER" || obj.StorageClass == "DEEP_ARCHIVE" {
			st, exp, found, err := activeRetrieve(s.db, obj.ID)
			if err != nil {
				return err
			}
			if r.Method == http.MethodHead {
				setObjectHeaders(w, obj, st, exp, found)
				w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
				w.WriteHeader(http.StatusOK)
				return nil
			}
			return errS3("InvalidObjectState",
				"The operation is not valid for the object's storage class ("+obj.StorageClass+") — run restore-object first",
				http.StatusForbidden)
		}
		return errS3("InvalidObjectState",
			"parts are still being archived — wait for the worker pass, or run restore-object",
			http.StatusForbidden)
	}
	st, exp, found, err := activeRetrieve(s.db, obj.ID)
	if err != nil {
		return err
	}
	c, err := newConcatReadSeekerCacheFor(r.Context(), s.cfg.cacheForLocator, paths)
	if err != nil {
		return err
	}
	defer c.Close()
	setObjectHeaders(w, obj, st, exp, found)
	http.ServeContent(w, r, key, obj.CreatedAt, c)
	return nil
}

// deleteObject implements S3 DeleteObject as a soft delete: the object
// is tombstoned (GET/HEAD/list stop seeing it; queued archives are
// cancelled; disk copies are dropped) and the tape bytes stay until
// the worker's repack pass reclaims the tape. Idempotent: a missing
// key also returns 204.
func (s *s3srv) deleteObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	// getAnyObjectIn (issue #63): a key whose only row is a LIVE
	// multipart placeholder used to 404 here — the operator could not
	// clear a failed upload and re-upload the key until the TTL sweep
	// tombstoned it. Deleting it now aborts the stranded upload with
	// the same softDeleteObject path the worker's sweep uses, so
	// queued part archives cancel and buffered parts are removed.
	obj, err := getAnyObjectIn(s.db, bucket, key)
	if err != nil {
		if !errors.Is(err, ErrNotFound) {
			return err // transient catalog failure is NOT "already gone"
		}
		w.WriteHeader(http.StatusNoContent) // never existed (or already deleted)
		return nil
	}
	if !canSee(s.user(r), obj.OwnerID) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	files, err := softDeleteObject(s.db, obj.ID)
	if err != nil {
		return err
	}
	for _, f := range files {
		if f != "" {
			_ = deleteCacheLogged(r.Context(), s.cfg.cacheForLocator(f), f, "DeleteObject "+key)
		}
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *s3srv) restoreObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	obj, err := getObjectIn(s.db, bucket, key)
	if err != nil {
		return notFoundOr(err, "NoSuchKey", "key does not exist")
	}
	if !canSee(s.user(r), obj.OwnerID) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	var req restoreRequestXML
	if len(body) > 0 {
		if err := xml.Unmarshal(body, &req); err != nil {
			return errS3("MalformedXML", "could not parse RestoreRequest", http.StatusBadRequest)
		}
	}
	days := req.Days
	if days == 0 {
		days = 1
	}
	if days < 1 || days > 30 {
		return errS3("InvalidArgument", "Days must be 1-30", http.StatusBadRequest)
	}
	st, _, found, err := activeRetrieve(s.db, obj.ID)
	if err != nil {
		return err
	}
	if found && st == "restored" {
		w.WriteHeader(http.StatusOK) // already restored — idempotent per S3
		return nil
	}
	if found {
		return errS3("RestoreAlreadyInProgress", "object restore is already in progress", http.StatusConflict)
	}
	// The bucket's bound pool is only the fallback: a restore queues
	// where the object's tapes are (createRetrieveRequest).
	pool, err := bucketPool(s.db, bucket)
	if err != nil {
		return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
	}
	if _, err := createRetrieveRequest(s.db, obj.ID, days, pool); err != nil {
		return err
	}
	noteUsageRestoreAccepted(w)
	w.WriteHeader(http.StatusAccepted)
	return nil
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

func (s *s3srv) initiateMultipart(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	// Tenancy guard, same rule as putObject: initiating an upload only
	// checks that the bucket EXISTS otherwise, any authenticated user
	// could park uploads in another user's bucket, holding the key
	// hostage (the owner's own PUT of it 409s) with objects the owner
	// cannot see. putPart and completeMultipart check the upload's
	// owner — which is the caller — so initiation is the gate.
	u := s.user(r)
	owner, err := bucketOwner(s.db, bucket)
	if err != nil {
		return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
	}
	if !canSee(u, owner) {
		return errS3("NoSuchBucket", "bucket does not exist", http.StatusNotFound)
	}
	cloudTier := isCloudTierRequest(r.Header)
	if cloudTier {
		// Cloud-tier retries may re-initiate over a completed object, but
		// only one in-flight multipart attempt per logical key is allowed.
		active, err := activeUploadByKey(s.db, bucket, key)
		if err != nil {
			return err
		}
		if active {
			return errS3("OperationAborted", "another upload of this key is already in progress — the previous attempt was abandoned; delete the key to clear it, or wait for the TTL sweep (v0 has no overwrite)", http.StatusConflict)
		}
	} else {
		// v0 has no overwrite; the upload's placeholder object row would
		// otherwise collide on objects_bucket_key_live_uniq and surface as
		// a 500. Say 409 like putObject does (issue #37) — and when the
		// collision is a LIVE PLACEHOLDER (abandoned upload, issue #63),
		// say so: the raw pq 500 made s3cmd retry forever while the key
		// stayed stranded until the TTL sweep.
		if prev, err := getAnyObjectIn(s.db, bucket, key); err == nil {
			if prev.UploadID != "" {
				return errS3("OperationAborted", "another upload of this key is already in progress — the previous attempt was abandoned; delete the key to clear it, or wait for the TTL sweep (v0 has no overwrite)", http.StatusConflict)
			}
			return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return err
	}
	uploadID := hex.EncodeToString(raw)
	// Pin the bucket's pool NOW (issue #39): putPart will queue into the
	// pinned pool no matter how the bucket is re-bound mid-upload.
	pool, err := bucketPool(s.db, bucket)
	if err != nil {
		return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
	}
	// Cloud-tier uploads use a temporary row key so the completed object
	// stays visible until the replacement proves it is identical bytes
	// at CompleteMultipartUpload. upload_key remains the logical key.
	storedKey := key
	if cloudTier {
		storedKey = cloudTierUploadKey(uploadID)
	}
	// The pre-check above narrows the race window to microseconds; if a
	// concurrent initiate still wins the INSERT, map the unique
	// violation to the same clean 409 instead of leaking `pq:` text.
	if err := createUpload(s.db, bucket, storedKey, key, uploadID, s.user(r).ID, usagePrincipal(s.user(r)), pool,
		userMetadataFromHeader(r.Header)); err != nil {
		if isUniqueViolation(err) {
			return errS3("OperationAborted", "another upload of this key is already in progress — the previous attempt was abandoned; delete the key to clear it, or wait for the TTL sweep (v0 has no overwrite)", http.StatusConflict)
		}
		return err
	}
	w.Header().Set("Content-Type", "application/xml")
	return xml.NewEncoder(w).Encode(initiateMultipartResult{
		Xmlns: s3XMLNS, Bucket: bucket, Key: key, UploadID: uploadID})
}

// putPart streams one part to the buffer, hashes it (md5 = S3 part
// ETag, sha256 = restore verifier), records it, and queues the part
// for tape — in the pool the upload PINNED at initiation, NOT the
// bucket's current binding: re-binding mid-upload used to split the
// object's tape files across two pools and brick its restores (note
// the object's owner-orphaned parts still queue with their own pool;
// issue #39).
func (s *s3srv) putPart(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	uploadID := r.URL.Query().Get("uploadId")
	part, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil || part < 1 || part > 10000 {
		return errS3("InvalidArgument", "partNumber must be 1-10000", http.StatusBadRequest)
	}
	objID, owner, pool, _, err := objectByUpload(s.db, bucket, key, uploadID)
	if err != nil {
		return notFoundOr(err, "NoSuchUpload", "upload does not exist")
	}
	if !canSee(s.user(r), owner) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	st, err := s.cfg.uploadCache().Put(r.Context(), fmt.Sprintf("part-%d-%05d-", objID, part), requestBody(r))
	if err != nil {
		return stageErr(err)
	}
	if st.Size == 0 {
		_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), st.Locator, "zero-length part")
		return errS3("EntityTooSmall", "part size must be > 0 (S3 minimum is 5MB for non-final parts)", http.StatusBadRequest)
	}
	if s.cfg.PartMaxBytes > 0 && st.Size > s.cfg.PartMaxBytes {
		_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), st.Locator, "oversized part")
		return errS3("EntityTooLarge",
			fmt.Sprintf("part size %d exceeds the configured maximum %d (TAPEBERG_PART_MAX_BYTES)", st.Size, s.cfg.PartMaxBytes),
			http.StatusBadRequest)
	}
	// Record the part AND re-queue its archiving in one transaction
	// (issue #36): the old two-step could crash between them, leaving a
	// live part with no queue entry and no retry. The replaced part's
	// staged/derived cache copy is deleted after commit — owning tx with
	// its bytes are catalog-only.
	var oldLocator string
	if terr := withTx(s.db, func(tx *sql.Tx) error {
		var err error
		oldLocator, err = insertPartTx(tx, objID, part, st.Size, st.MD5, st.SHA256, st.Locator)
		if err != nil {
			return err
		}
		return createArchiveRequest(tx, objID, pool, part)
	}); terr != nil {
		_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), st.Locator, "part catalog rollback")
		return terr
	}
	if oldLocator != "" && oldLocator != st.Locator {
		_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), oldLocator, "replaced part")
	}
	noteUsageBytesReceived(w, st.Size)
	w.Header().Set("ETag", `"`+st.MD5+`"`)
	w.WriteHeader(http.StatusOK)
	return nil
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

// multipartETagFromRequest reconstructs the S3 md5-of-md5s ETag from a
// CompleteMultipartUpload body. Used to recognize an exact replay after
// the upload already completed (issue #92).
func multipartETagFromRequest(req completeMultipartXML) string {
	h := md5.New()
	for _, lp := range req.Parts {
		raw, err := hex.DecodeString(strings.Trim(lp.ETag, `"`))
		if err != nil {
			return ""
		}
		h.Write(raw)
	}
	return hex.EncodeToString(h.Sum(nil)) + "-" + strconv.Itoa(len(req.Parts))
}

func writeCompleteResult(w http.ResponseWriter, r *http.Request, bucket, key, etag string) error {
	w.Header().Set("Content-Type", "application/xml")
	return xml.NewEncoder(w).Encode(completeMultipartResult{
		Xmlns:    s3XMLNS,
		Location: "http://" + r.Host + "/" + bucket + "/" + key,
		Bucket:   bucket, Key: key, ETag: etag,
	})
}

func (s *s3srv) completeMultipart(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	uploadID := r.URL.Query().Get("uploadId")
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	var req completeMultipartXML
	if err := xml.Unmarshal(body, &req); err != nil {
		return errS3("MalformedXML", "could not parse CompleteMultipartUpload", http.StatusBadRequest)
	}
	if len(req.Parts) == 0 {
		return errS3("MalformedXML", "no parts listed", http.StatusBadRequest)
	}
	objID, owner, _, storedKey, err := objectByUpload(s.db, bucket, key, uploadID)
	if err != nil {
		// A retry of the same CompleteMultipartUpload after a successful
		// completion must be idempotent for cloud-tier objects. The
		// upload_id is gone, but the completed object's ETag proves the
		// request is the same one (issue #92).
		if errors.Is(err, ErrNotFound) {
			reqETag := multipartETagFromRequest(req)
			if reqETag != "" {
				if existing, eerr := getObjectIn(s.db, bucket, key); eerr == nil &&
					existing.Metadata["rgwx-source-key"] != "" &&
					strings.EqualFold(existing.Etag, reqETag) {
					if !canSee(s.user(r), existing.OwnerID) {
						return errS3("AccessDenied", "access denied", http.StatusForbidden)
					}
					return writeCompleteResult(w, r, bucket, key, existing.Etag)
				}
			}
		}
		return notFoundOr(err, "NoSuchUpload", "upload does not exist")
	}
	if !canSee(s.user(r), owner) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	parts, err := listParts(s.db, objID)
	if err != nil {
		return err
	}
	byNumber := make(map[int]PartRow, len(parts))
	for _, p := range parts {
		byNumber[p.Number] = p
	}
	// S3 semantics: only the listed parts become the object; catalog
	// parts not listed are dropped (their tape files, if written,
	// become dead space).
	listed := make(map[int]bool, len(req.Parts))
	for _, lp := range req.Parts {
		p, ok := byNumber[lp.PartNumber]
		if !ok {
			return errS3("InvalidPart", fmt.Sprintf("part %d was not uploaded", lp.PartNumber), http.StatusBadRequest)
		}
		if et := strings.Trim(lp.ETag, `"`); et != "" && !strings.EqualFold(et, p.MD5) {
			return errS3("InvalidPart", fmt.Sprintf("part %d ETag mismatch (got %s, have %s)", lp.PartNumber, lp.ETag, p.MD5), http.StatusBadRequest)
		}
		var st string
		qerr := s.db.QueryRow(`SELECT state FROM archive_requests
			WHERE object_id = $1 AND part_number = $2
			ORDER BY id DESC LIMIT 1`, objID, lp.PartNumber).Scan(&st)
		if errors.Is(qerr, sql.ErrNoRows) {
			return errS3("InvalidPart", fmt.Sprintf("part %d has no archive request", lp.PartNumber), http.StatusBadRequest)
		}
		if qerr != nil {
			return qerr
		}
		if st == "failed" {
			return errS3("InvalidPart", fmt.Sprintf("part %d failed to archive: see the request error", lp.PartNumber), http.StatusBadRequest)
		}
		listed[lp.PartNumber] = true
	}
	// S3 contract: every listed part except the FINAL one must meet
	// the minimum size (on tape, small parts shoe-shine the drive).
	// The highest listed part number is final.
	maxPart := 0
	for _, lp := range req.Parts {
		if lp.PartNumber > maxPart {
			maxPart = lp.PartNumber
		}
	}
	for _, lp := range req.Parts {
		p := byNumber[lp.PartNumber]
		if lp.PartNumber != maxPart && s.cfg.PartMinBytes > 0 && p.Size < s.cfg.PartMinBytes {
			return errS3("EntityTooSmall",
				fmt.Sprintf("part %d is %d bytes; non-final parts must be at least %d (TAPEBERG_PART_MIN_BYTES)",
					lp.PartNumber, p.Size, s.cfg.PartMinBytes),
				http.StatusBadRequest)
		}
	}
	// S3-style multipart ETag: md5 of the concatenated binary part md5s.
	h := md5.New()
	var newSize int64
	for _, lp := range req.Parts {
		p := byNumber[lp.PartNumber]
		newSize += p.Size
		raw, _ := hex.DecodeString(p.MD5)
		h.Write(raw)
	}
	etag := hex.EncodeToString(h.Sum(nil)) + "-" + strconv.Itoa(len(req.Parts))
	// A completed key must be free, except for a cloud-tier retry whose
	// replacement upload proves it is the same bytes. The old object
	// stays visible until this point; only an identical re-upload is
	// accepted, and then the duplicate upload is discarded (issue #92).
	existing, existErr := getObjectIn(s.db, bucket, key)
	if existErr == nil {
		if storedKey != key && existing.Size == newSize && strings.EqualFold(existing.Etag, etag) {
			paths, derr := softDeleteObject(s.db, objID)
			if derr != nil {
				return derr
			}
			for _, p := range paths {
				if p != "" {
					_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), p, "duplicate multipart upload")
				}
			}
			return writeCompleteResult(w, r, bucket, key, existing.Etag)
		}
		return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
	}
	if !errors.Is(existErr, ErrNotFound) {
		return existErr
	}
	if storedKey != key {
		// A normal (non-cloud-tier) upload may have claimed the real key
		// while this cloud-tier attempt was in flight. Do not let the
		// temporary-key completion collide with it.
		if _, aerr := getAnyObjectIn(s.db, bucket, key); aerr == nil {
			return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
		} else if !errors.Is(aerr, ErrNotFound) {
			return aerr
		}
	}
	// Drops for unlisted parts AND the completion update share one
	// transaction (issues #34/#36/#37: a crash mid-loop left the
	// catalog half-dropped; #37 moved the key check earlier, this makes
	// the remainder atomic). File removals happen after commit — they
	// are catalog-invisible either way.
	oldPaths := []string{}
	for _, p := range parts {
		if !listed[p.Number] {
			oldPaths = append(oldPaths, p.DiskPath)
		}
	}
	if terr := withTx(s.db, func(tx *sql.Tx) error {
		for _, p := range parts {
			if !listed[p.Number] {
				if err := dropPartTx(tx, objID, p.Number); err != nil {
					return err
				}
			}
		}
		return completeUpload(tx, objID, key, etag)
	}); terr != nil {
		return terr
	}
	for _, op := range oldPaths {
		if op != "" {
			_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), op, "unlisted multipart part")
		}
	}
	return writeCompleteResult(w, r, bucket, key, etag)
}

func (s *s3srv) abortMultipart(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	uploadID := r.URL.Query().Get("uploadId")
	objID, owner, _, _, err := objectByUpload(s.db, bucket, key, uploadID)
	if err != nil {
		return notFoundOr(err, "NoSuchUpload", "upload does not exist")
	}
	if !canSee(s.user(r), owner) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	// Abort kills the in-progress object the same way a delete kills
	// a finished one: a tombstone. Queued/assigned part archives are
	// cancelled; buffered disk parts are removed now; parts already
	// on tape stay as dead bytes until repack reclaims them (the
	// worker may even be mid-write — the tombstone is what makes
	// those bytes dead, so hard-DELETEing here would lose the
	// accounting AND trip object_shards' foreign key).
	paths, err := softDeleteObject(s.db, objID)
	if err != nil {
		return err
	}
	for _, p := range paths {
		_ = deleteCacheLogged(r.Context(), s.cfg.uploadCache(), p, "AbortMultipartUpload")
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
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

func (s *s3srv) listUploadParts(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	uploadID := r.URL.Query().Get("uploadId")
	objID, owner, _, _, err := objectByUpload(s.db, bucket, key, uploadID)
	if err != nil {
		return notFoundOr(err, "NoSuchUpload", "upload does not exist")
	}
	if !canSee(s.user(r), owner) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	parts, err := listParts(s.db, objID)
	if err != nil {
		return err
	}
	out := listPartsResult{Xmlns: s3XMLNS, Bucket: bucket, Key: key, UploadID: uploadID}
	for _, p := range parts {
		out.Parts = append(out.Parts, struct {
			PartNumber   int    `xml:"PartNumber"`
			ETag         string `xml:"ETag"`
			Size         int64  `xml:"Size"`
			LastModified string `xml:"LastModified"`
		}{p.Number, p.MD5, p.Size, time.Now().UTC().Format(time.RFC3339)})
	}
	w.Header().Set("Content-Type", "application/xml")
	return xml.NewEncoder(w).Encode(out)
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
