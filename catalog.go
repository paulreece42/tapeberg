// Catalog: the PostgreSQL layer. The catalog owns STATE; the tape owns BYTES.
// The worker owns all state transitions; the CLI only INSERTs and SELECTs.
package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lib/pq"
)

// ErrNotFound is returned when a catalog row does not exist.
var ErrNotFound = errors.New("not found")

func openDB(url string) (*sql.DB, error) {
	db, err := sql.Open("postgres", url)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("catalog unreachable: %w", err)
	}
	return db, nil
}

type Object struct {
	ID           int64
	Key          string
	Size         int64
	SHA256       string
	Etag         string // S3 ETag: md5 (single put) or md5-of-md5s-N (multipart); "" = present sha256
	StorageClass string
	DiskPath     string // "" when tape-only
	OwnerID      int64  // 0 = system (CLI ingests, legacy rows)
	CreatedAt    time.Time
	UploadID     string            // non-empty = live multipart placeholder (issue #63 limbo)
	Metadata     map[string]string // S3 x-amz-meta-* user metadata (issue #91)
}

// encodeUserMetadata renders the map for the jsonb column. Empty maps
// store as '{}' so the column stays NOT NULL and callers can scan it
// unconditionally.
func encodeUserMetadata(m map[string]string) string {
	if len(m) == 0 {
		return "{}"
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(b)
}

// decodeUserMetadata parses the jsonb column. Unknown/corrupt values
// degrade to no metadata rather than failing an object read.
func decodeUserMetadata(raw []byte) map[string]string {
	if len(raw) == 0 {
		return nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	return m
}

// etagOf is what object-serving code presents as the S3 ETag: the
// proper md5 etag when known, else the stored sha256 (legacy rows).
func (o *Object) etagOf() string {
	if o.Etag != "" {
		return o.Etag
	}
	return o.SHA256
}

// dbi is what catalog helpers talk to: *sql.DB for plain statements,
// *sql.Tx inside withTx-scoped lanes (multipart parts, ingest).
type dbi interface {
	Exec(query string, args ...any) (sql.Result, error)
	QueryRow(query string, args ...any) *sql.Row
}

// withTx wraps fn in a catalog transaction: commit on nil, rollback on
// error. The part lanes used to run 2-5 standalone UPDATE/INSERTs with
// an fsync between each — a crash split them (issues #34/#36/#38).
func withTx(db *sql.DB, fn func(tx *sql.Tx) error) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func bucketIDByName(db dbi, name string) (int64, error) {
	var id int64
	err := db.QueryRow(`SELECT id FROM buckets WHERE name = $1`, name).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("bucket %q: %w", name, ErrNotFound)
	}
	return id, err
}

func createBucketIfAbsent(db *sql.DB, name, pool string, owner int64, ownerUID string) error {
	return insertBucket(db, name, pool, owner, ownerUID)
}

func insertBucket(db *sql.DB, name, pool string, owner int64, ownerUID string) error {
	if ownerUID == "" {
		ownerUID = "system"
	}
	_, err := db.Exec(`INSERT INTO buckets (name, pool, owner_id, owner_uid) VALUES ($1, $2, NULLIF($3,0), $4)
		ON CONFLICT (name) DO NOTHING`, name, pool, owner, ownerUID)
	return err
}

// bucketOwner reports the bucket's owner (0 = system-owned).
func bucketOwner(db *sql.DB, name string) (int64, error) {
	var o sql.NullInt64
	err := db.QueryRow(`SELECT owner_id FROM buckets WHERE name = $1`, name).Scan(&o)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("bucket %q: %w", name, ErrNotFound)
	}
	return o.Int64, err
}

// bucketPool reports the tape pool a bucket archives into. The binding
// is what makes pools visible in the S3 API: bucket = pool = tape set.
func bucketPool(db *sql.DB, name string) (string, error) {
	var pool string
	err := db.QueryRow(`SELECT pool FROM buckets WHERE name = $1`, name).Scan(&pool)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("bucket %q: %w", name, ErrNotFound)
	}
	return pool, err
}

type BucketRow struct {
	Name    string
	Created time.Time
}

// listEntry is one rendered ListBucketResult line: either a real
// object (obj set) or a rolled-up "directory" (common set, the full
// common prefix including the delimiter).
type listEntry struct {
	obj    *Object
	common string
}

// insertObject records an already-staged disk copy as a STANDARD object.
func insertObject(db dbi, bucket, key string, size int64, sha256hex, etag, diskPath string, owner int64, ownerUID string, meta map[string]string) (*Object, error) {
	bid, err := bucketIDByName(db, bucket)
	if err != nil {
		return nil, err
	}
	if ownerUID == "" {
		ownerUID = "system"
	}
	o := &Object{Key: key, Size: size, SHA256: sha256hex, Etag: etag, StorageClass: "STANDARD", DiskPath: diskPath, OwnerID: owner, Metadata: meta}
	err = db.QueryRow(`
		INSERT INTO objects (bucket_id, key, upload_key, size_bytes, sha256, etag, storage_class, disk_path, owner_id, owner_uid, user_metadata)
		VALUES ($1, $2, $2, $3, $4, NULLIF($5,''), 'STANDARD', $6, NULLIF($7, 0), $9, $8::jsonb) RETURNING id`,
		bid, key, size, sha256hex, etag, diskPath, owner, encodeUserMetadata(meta), ownerUID).Scan(&o.ID)
	if isUniqueViolation(err) {
		return nil, fmt.Errorf("object %q already exists (v0 has no overwrite)", key)
	}
	if err != nil {
		return nil, err
	}
	return o, nil
}

func isUniqueViolation(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "23505"
}

type ArchiveReq struct {
	ID         int64
	ObjectID   int64
	Key        string
	Size       int64
	DiskPath   string
	PartNumber int
}

type Tape struct {
	ID            int64
	Barcode       string
	CapacityBytes int64
	WrittenBytes  int64
}

// RepackTape is a tape whose dead (deleted-object) share makes it
// worth rewriting: live files move to other tapes, the source retires.
type RepackTape struct {
	ID      int64
	Barcode string
	Written int64
	Live    int64
	Dead    int64 // Written - Live
}

// LiveTapeFile is one file to re-archive during repack.
type LiveTapeFile struct {
	TapeFileID   int64
	ObjectID     int64
	PartNumber   int64
	PhysicalFile int64
	Size         int64
	Sha256       string // object's (or part's) verifier
	ShardNumber  int64  // >= 0 for RAIT shards, -1 for whole files
}

// ECConfig is a pool's (or frozen object's) erasure-coding policy:
// k data + m parity shards, one shard per tape.
type ECConfig struct{ K, M int }

// ShardPlacement is where one shard lives (and how to check it).
type ShardPlacement struct {
	TapeID       int64
	Barcode      string
	PhysicalFile int64
	Size         int64
	ShardNumber  int64
	SHA256       string
}

func objectToStandardMultipart(db *sql.DB, objectID int64) error {
	_, err := db.Exec(`UPDATE objects SET storage_class = 'STANDARD', disk_path = NULL WHERE id = $1`, objectID)
	return err
}

func objectToGlacier(db *sql.DB, objectID int64) error {
	_, err := db.Exec(`UPDATE objects SET storage_class='GLACIER', disk_path=NULL WHERE id=$1`, objectID)
	return err
}

func objectToStandard(db *sql.DB, objectID int64, path string) error {
	_, err := db.Exec(`UPDATE objects SET storage_class='STANDARD', disk_path=$2 WHERE id=$1`, objectID, path)
	return err
}

// errSpansPools marks the one permanent placementPool failure (as
// opposed to a transient DB error, which must not fail a restore).
var errSpansPools = errors.New("a restore is served by one library, but the object spans several pools")

// ---- multipart uploads ----
// Parts stay parts on disk and tape; the S3/CLI layer merges them.
// Each part is one atomic tape file (parts are <= 5GB), so objects
// larger than any single tape archive as many parts.

type PartRow struct {
	Number   int
	Size     int64
	MD5      string
	SHA256   string
	DiskPath string // "" when tape-only
}

// PartTapeFile locates one part's bytes for restoreOne.
type PartTapeFile struct {
	PartRow
	Barcode      string
	PhysicalFile int64
}

type RetrieveReq struct {
	ID         int64
	ObjectID   int64
	Key        string
	SHA256     string
	PinDays    int
	ObjectSize int64
}

type TapeFileLoc struct {
	TapeID       int64
	Barcode      string
	ArchiveID    int64
	PhysicalFile int64
}

// ---- pin expiry sweep ----

type ExpiredRow struct {
	ReqID    int64
	ObjectID int64
	DiskPath string
}
