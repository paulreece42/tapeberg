// S3 multipart upload: initiate, stream parts into the buffer, and
// complete/abort/list-parts, reconstructing the S3 md5-of-md5s ETag.

package main

import (
	"crypto/md5"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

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
