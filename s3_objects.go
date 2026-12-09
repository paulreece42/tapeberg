// S3 object operations: PutObject (new and cloud-tier re-PUT),
// GetObject/HEAD (single and multipart), RestoreObject, DeleteObject.

package main

import (
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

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
