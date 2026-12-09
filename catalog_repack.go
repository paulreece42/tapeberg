// Placement changes after the fact: soft deletes, repack candidate
// selection, and recording moved/added tape files.

package main

import (
	"database/sql"
	"errors"
)

// softDeleteObject tombstones the object (delete marker), cancels its
// queued archive requests, and clears catalog disk references; the
// caller removes the returned files. Tape bytes stay until the repack
// pass reclaims them.
func softDeleteObject(db *sql.DB, objectID int64) (removedFiles []string, err error) {
	var path sql.NullString
	// RETURNING on an UPDATE reports the NEW row, so selecting
	// disk_path there would see the NULL this statement just wrote and
	// the caller would never remove the cached bytes. Capture the old
	// locator through a CTE and return that instead.
	err = db.QueryRow(`WITH target AS (
		SELECT id, disk_path FROM objects WHERE id = $1 AND deleted_at IS NULL
	)
	UPDATE objects o SET deleted_at = now(), disk_path = NULL
	FROM target t
	WHERE o.id = t.id AND o.deleted_at IS NULL
	RETURNING t.disk_path`, objectID).Scan(&path)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil // already deleted — idempotent
	}
	if err != nil {
		return nil, err
	}
	if path.String != "" {
		removedFiles = append(removedFiles, path.String)
	}
	if _, err := db.Exec(`UPDATE archive_requests SET state='cancelled', updated_at=now()
		WHERE object_id = $1 AND state IN ('pending','assigned')`, objectID); err != nil {
		return nil, err
	}
	// Part disk copies too (multipart buffered or pinned). SELECT the
	// paths FIRST: RETURNING would report the post-UPDATE value (NULL,
	// since we just nulled it) and the scan would fail — which leaked
	// buffered part files on every delete/abort of an object whose
	// parts were not yet on tape.
	rows, err := db.Query(`SELECT disk_path FROM object_parts
		WHERE object_id = $1 AND disk_path IS NOT NULL`, objectID)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			rows.Close()
			return nil, err
		}
		removedFiles = append(removedFiles, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if _, err := db.Exec(`UPDATE object_parts SET disk_path = NULL
		WHERE object_id = $1 AND disk_path IS NOT NULL`, objectID); err != nil {
		return nil, err
	}
	return removedFiles, nil
}

// repackCandidates lists tapes in the pool whose dead bytes meet the
// threshold (dead >= pct% of written). CTA-style repack.
func repackCandidates(db *sql.DB, pool string, pct int) ([]RepackTape, error) {
	rows, err := db.Query(`
		SELECT t.id, t.barcode, t.written_bytes,
		       COALESCE(sum(tf.size_bytes) FILTER (
		         WHERE o.deleted_at IS NULL), 0) AS live
		FROM tapes t
		JOIN tape_pools p ON p.id = t.pool_id
		LEFT JOIN tape_files tf ON tf.tape_id = t.id
		LEFT JOIN objects o ON o.id = tf.object_id
		WHERE p.name = $1 AND t.state IN ('active','full') AND t.written_bytes > 0
		GROUP BY t.id, t.barcode, t.written_bytes
		HAVING t.written_bytes - COALESCE(sum(tf.size_bytes) FILTER (
		          WHERE o.deleted_at IS NULL), 0)
		       >= ($2::numeric / 100.0) * t.written_bytes
		ORDER BY t.id`, pool, pct)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepackTape
	for rows.Next() {
		var t RepackTape
		if err := rows.Scan(&t.ID, &t.Barcode, &t.Written, &t.Live); err != nil {
			return nil, err
		}
		t.Dead = t.Written - t.Live
		out = append(out, t)
	}
	return out, rows.Err()
}

// liveTapeFiles lists the source tape's live files in write order.
// The verifier is the SHARD's sha for RAIT shards (a shard's bytes do
// not hash to the object's sha), the part's for multipart parts, and
// the object's otherwise.
func liveTapeFiles(db *sql.DB, tapeID int64) ([]LiveTapeFile, error) {
	rows, err := db.Query(`
		SELECT tf.id, tf.object_id, tf.part_number, tf.physical_file, tf.size_bytes,
		       COALESCE(os.sha256, op.sha256, o.sha256), COALESCE(tf.shard_number, -1)
		FROM tape_files tf
		JOIN objects o ON o.id = tf.object_id
		LEFT JOIN object_parts op
		  ON op.object_id = tf.object_id AND op.part_number = tf.part_number
		LEFT JOIN object_shards os
		  ON os.object_id = tf.object_id AND os.part_number = tf.part_number
		 AND os.shard_number = tf.shard_number
		WHERE tf.tape_id = $1 AND o.deleted_at IS NULL
		ORDER BY tf.physical_file`, tapeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LiveTapeFile
	for rows.Next() {
		var f LiveTapeFile
		if err := rows.Scan(&f.TapeFileID, &f.ObjectID, &f.PartNumber, &f.PhysicalFile, &f.Size, &f.Sha256, &f.ShardNumber); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// moveTapeFile records that a live file now lives at a new position:
// delete the old placement row, insert the new one. Shards keep their
// shard number. The old bytes become dead space on the source tape
// (which is being retired).
func moveTapeFile(db *sql.DB, oldTapeFileID, tapeID, objectID, partNumber, shardNumber, archiveID, physicalFile, size int64) error {
	if _, err := db.Exec(`DELETE FROM tape_files WHERE id = $1`, oldTapeFileID); err != nil {
		return err
	}
	if shardNumber >= 0 {
		return insertShardTapeFile(db, tapeID, objectID, partNumber, shardNumber, archiveID, physicalFile, size)
	}
	return insertTapeFile(db, tapeID, objectID, partNumber, archiveID, physicalFile, size)
}

func addTapeWritten(db *sql.DB, tapeID, n int64) error {
	_, err := db.Exec(`UPDATE tapes SET written_bytes = written_bytes + $2, updated_at=now() WHERE id=$1`, tapeID, n)
	return err
}

func nextArchiveID(db *sql.DB, tapeID int64) (int64, error) {
	var id int64
	err := db.QueryRow(`SELECT COALESCE(MAX(archive_id), 0) + 1 FROM tape_files WHERE tape_id = $1`, tapeID).Scan(&id)
	return id, err
}

func insertTapeFile(db *sql.DB, tapeID, objectID, partNumber, archiveID, physicalFile, size int64) error {
	_, err := db.Exec(`INSERT INTO tape_files (tape_id, object_id, part_number, archive_id, physical_file, size_bytes)
		VALUES ($1, $2, $3, $4, $5, $6)`, tapeID, objectID, partNumber, archiveID, physicalFile, size)
	return err
}
