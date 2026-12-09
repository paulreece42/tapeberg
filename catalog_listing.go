// Object/bucket listing shared by the S3 layer: visibility scoping,
// pagination with resumption tokens, and LIKE escaping.

package main

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// listBucketsFor scopes bucket visibility: admins see all buckets,
// users only their own (system-owned buckets are admin-only, like
// CLI-ingested objects).
func listBucketsFor(db *sql.DB, u AuthUser) ([]BucketRow, error) {
	q := `SELECT name, created_at FROM buckets`
	args := []interface{}{}
	if !u.IsAdmin {
		q += ` WHERE owner_id = $1`
		args = append(args, u.ID)
	}
	q += ` ORDER BY name`
	rows, err := db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BucketRow
	for rows.Next() {
		var b BucketRow
		if err := rows.Scan(&b.Name, &b.Created); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// listObjectsFor scopes object listing the same way.
// listAllOrdered returns every live object under prefix, key-ordered
// by BYTE order (COLLATE "C": listing cursors must be order-stable
// whatever the database locale). The prefix is matched with an escaped
// LIKE so client prefixes containing % or _ (legal S3 key bytes) are
// literals, not wildcards (issue #64). Buckets were already listed
// without a LIMIT before this change; the catalog stays small enough
// that pagination precision beats a halfway cursor (the paging is
// exact and unit-tested in paginateAndRollup).
func listAllOrdered(db *sql.DB, bucket, prefix string, u AuthUser) ([]Object, error) {
	q := `
		SELECT o.id, o.key, o.size_bytes, COALESCE(o.sha256,''), COALESCE(o.etag,''), o.storage_class,
		       COALESCE(o.disk_path,''), o.created_at
		FROM objects o JOIN buckets b ON b.id = o.bucket_id
		WHERE b.name = $1
		  AND ($2 = '' OR o.key LIKE $2 || '%' ESCAPE '\')
		  AND o.upload_id IS NULL AND o.deleted_at IS NULL`
	args := []interface{}{bucket, escapeLike(prefix)}
	if !u.IsAdmin {
		q += ` AND o.owner_id = $3`
		args = append(args, u.ID)
	}
	q += ` ORDER BY o.key COLLATE "C"`
	rows, err := db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Object
	for rows.Next() {
		var o Object
		if err := rows.Scan(&o.ID, &o.Key, &o.Size, &o.SHA256, &o.Etag, &o.StorageClass, &o.DiskPath, &o.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// paginateAndRollup slices an ordered key list into one
// ListBucketResult page (issue #64): entries before marker are skipped
// (our own opaque markers are `k:<key>` for keys and `g:<group>` for
// common prefixes — a resumption can't accidentally re-show a
// rolled-up group's remaining keys, which a bare group-name marker
// would); when a delimiter is set, everything under the same common
// prefix folds into ONE entry that counts once toward maxKeys,
// S3-style. Returns the page and truncated; the next-page marker is
// entryMarker(page[len(page)-1]) when truncated.
func paginateAndRollup(objs []Object, prefix, marker, delim string, maxKeys int) (page []listEntry, truncated bool) {
	skip := func(k string) bool {
		switch {
		case marker == "":
			return false
		case strings.HasPrefix(marker, "g:"):
			// The shown group was already rendered: everything before
			// it AND everything under it (incl. the bare "dir/" key)
			// is gone (issue #64).
			group := marker[2:]
			return k <= group || strings.HasPrefix(k, group)
		case strings.HasPrefix(marker, "k:"):
			m := marker[2:]
			return k <= m
		default: // client-minted V1 marker: a plain key
			return k <= marker
		}
	}
	// C-collate order groups delimiting runs; a run folds to one entry.
	var lastGroup string
	for i := range objs {
		k := objs[i].Key
		if skip(k) {
			continue
		}
		isGroup := false
		group := ""
		if delim != "" && strings.HasPrefix(k, prefix) {
			rel := k[len(prefix):]
			if j := strings.Index(rel, delim); j >= 0 {
				group = k[:len(prefix)+j+len(delim)]
				isGroup = true
			}
		}
		if isGroup && group == lastGroup {
			continue // same rolled-up group, already on the page
		}
		if len(page) >= maxKeys {
			// Page is full: truncated only if THIS entry would have
			// been new — otherwise clients loop forever re-walking a
			// final exactly-full page (the IsTruncated-lies trap).
			truncated = true
			break
		}
		if isGroup {
			lastGroup = group
			page = append(page, listEntry{common: group})
			continue
		}
		page = append(page, listEntry{obj: &objs[i]})
	}
	return page, truncated
}

// entryMarker renders the resumption token for the last page entry.
func entryMarker(e listEntry) string {
	if e.common != "" {
		return "g:" + e.common
	}
	return "k:" + e.obj.Key
}

// escapeLike escapes LIKE metacharacters for use with ESCAPE '\': a
// client prefix of `100%_files` must match the literal string, not
// everything starting "100" + any two chars (issue #64).
func escapeLike(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '\\', '%', '_':
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// getAnyObjectIn is getObjectIn WITHOUT the `upload_id IS NULL`
// filter: it also returns live multipart placeholders (issue #63).
// Callers that must treat the placeholder state differently (409
// messaging, abort-on-delete) read o.UploadID; plain consumers keep
// using getObjectIn so a limbo upload never masquerades as an object.
func getAnyObjectIn(db *sql.DB, bucket, key string) (*Object, error) {
	bid, err := bucketIDByName(db, bucket)
	if err != nil {
		return nil, err
	}
	o := &Object{Key: key}
	var sha, path, upid sql.NullString
	var owner sql.NullInt64
	var meta []byte
	err = db.QueryRow(`
		SELECT id, size_bytes, sha256, COALESCE(etag,''), storage_class, disk_path, created_at, owner_id, upload_id,
		       COALESCE(user_metadata, '{}'::jsonb)
		FROM objects WHERE bucket_id = $1 AND key = $2
		  AND deleted_at IS NULL`, bid, key).
		Scan(&o.ID, &o.Size, &sha, &o.Etag, &o.StorageClass, &path, &o.CreatedAt, &owner, &upid, &meta)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("object %q: %w", key, ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	o.SHA256 = sha.String
	o.DiskPath = path.String
	if owner.Valid {
		o.OwnerID = owner.Int64
	}
	o.UploadID = upid.String
	o.Metadata = decodeUserMetadata(meta)
	return o, nil
}

func getObjectIn(db *sql.DB, bucket, key string) (*Object, error) {
	bid, err := bucketIDByName(db, bucket)
	if err != nil {
		return nil, err
	}
	o := &Object{Key: key}
	var sha, path sql.NullString
	var owner sql.NullInt64
	var meta []byte
	err = db.QueryRow(`
		SELECT id, size_bytes, sha256, COALESCE(etag,''), storage_class, disk_path, created_at, owner_id,
		       COALESCE(user_metadata, '{}'::jsonb)
		FROM objects WHERE bucket_id = $1 AND key = $2 AND upload_id IS NULL
		  AND deleted_at IS NULL`, bid, key).
		Scan(&o.ID, &o.Size, &sha, &o.Etag, &o.StorageClass, &path, &o.CreatedAt, &owner, &meta)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("object %q: %w", key, ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	o.SHA256, o.DiskPath, o.OwnerID = sha.String, path.String, owner.Int64
	o.Metadata = decodeUserMetadata(meta)
	return o, nil
}
