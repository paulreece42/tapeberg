// The archive queue: request lifecycle (pending -> assigned ->
// written/failed), tape selection for new writes, and the state
// transitions the worker drives.

package main

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// ---- archive queue ----

func createArchiveRequest(db dbi, objectID int64, pool string, part int) error {
	_, err := db.Exec(`INSERT INTO archive_requests (object_id, pool, part_number) VALUES ($1, $2, $3)`, objectID, pool, part)
	return err
}

func pendingArchives(db *sql.DB, pool string) ([]ArchiveReq, error) {
	rows, err := db.Query(`
		SELECT r.id, r.object_id, o.key,
		       COALESCE(op.size_bytes, o.size_bytes),
		       COALESCE(op.disk_path, o.disk_path),
		       r.part_number
		FROM archive_requests r
		JOIN objects o ON o.id = r.object_id
		LEFT JOIN object_parts op
		  ON op.object_id = r.object_id AND op.part_number = r.part_number
		WHERE r.state = 'pending' AND r.pool = $1 AND o.deleted_at IS NULL
		ORDER BY r.requested_at`, pool)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ArchiveReq
	for rows.Next() {
		var r ArchiveReq
		var path sql.NullString
		if err := rows.Scan(&r.ID, &r.ObjectID, &r.Key, &r.Size, &path, &r.PartNumber); err != nil {
			return nil, err
		}
		r.DiskPath = path.String
		out = append(out, r)
	}
	return out, rows.Err()
}

// pickTapeExcluding is pickTape minus one tape (the repack source).
func pickTapeExcluding(db *sql.DB, pool string, size int64, exclude int64, fullFloorPct int) (*Tape, error) {
	q := `SELECT t.id, t.barcode, t.capacity_bytes, t.written_bytes
		FROM tapes t JOIN tape_pools p ON p.id = t.pool_id
		WHERE p.name = $2 AND t.state = 'active' AND NOT t.is_cleaning
		  AND t.id != $3 AND t.written_bytes + $1 <= t.capacity_bytes
		  AND ($4 <= 0 OR t.capacity_bytes - t.written_bytes >= t.capacity_bytes * $4 / 100)
		ORDER BY t.written_bytes DESC, t.id ASC LIMIT 1`
	t := &Tape{}
	err := db.QueryRow(q, size, pool, exclude, fullFloorPct).
		Scan(&t.ID, &t.Barcode, &t.CapacityBytes, &t.WrittenBytes)
	if errors.Is(err, sql.ErrNoRows) {
		// Every tape is full-enough (or nothing fits): fall back to the
		// least-written one without the floor and let the drive's EOM
		// be the judge — a shrinking pool must still drain (issue #58).
		err = db.QueryRow(`SELECT t.id, t.barcode, t.capacity_bytes, t.written_bytes
			FROM tapes t JOIN tape_pools p ON p.id = t.pool_id
			WHERE p.name = $2 AND t.state = 'active' AND NOT t.is_cleaning
			  AND t.id != $3 AND t.written_bytes + $1 <= t.capacity_bytes
			ORDER BY t.written_bytes ASC, t.id ASC LIMIT 1`, size, pool, exclude).
			Scan(&t.ID, &t.Barcode, &t.CapacityBytes, &t.WrittenBytes)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("no active tape in pool %q fits %d bytes: %w", pool, size, ErrNotFound)
	}
	return t, err
}

// pickTape chooses, from the configured pool, the most-written active
// tape that nominally still fits the object (fills tapes in sequence,
// CTA-style); ties break to the lowest tape id so the fill order is
// deterministic. Tapes past fullFloorPct of FREE capacity (default 5%)
// count as "full enough" and are skipped for new writes (issue #58) —
// on a manual changer topping off the last 2% costs a human tape dance
// for nothing, and written_bytes drifts a few percent from real media
// anyway. When nothing floor-eligible fits, the floor is lifted: the
// least-written tape gets the job (fallback, drive's EOM is the
// judge) so a shrinking pool still drains. Pool isolation keeps one
// rig's tapes (e.g. an mhvtl dev library) invisible to another's
// worker.
func pickTape(db *sql.DB, pool string, size int64, fullFloorPct int) (*Tape, error) {
	q := `SELECT t.id, t.barcode, t.capacity_bytes, t.written_bytes
		FROM tapes t JOIN tape_pools p ON p.id = t.pool_id
		WHERE p.name = $2 AND t.state = 'active' AND NOT t.is_cleaning
		  AND t.written_bytes + $1 <= t.capacity_bytes
		  AND ($3 <= 0 OR t.capacity_bytes - t.written_bytes >= t.capacity_bytes * $3 / 100)
		ORDER BY t.written_bytes %s, t.id ASC LIMIT 1`
	t := &Tape{}
	err := db.QueryRow(fmt.Sprintf(q, "DESC"), size, pool, fullFloorPct).
		Scan(&t.ID, &t.Barcode, &t.CapacityBytes, &t.WrittenBytes)
	if errors.Is(err, sql.ErrNoRows) {
		err = db.QueryRow(`SELECT t.id, t.barcode, t.capacity_bytes, t.written_bytes
			FROM tapes t JOIN tape_pools p ON p.id = t.pool_id
			WHERE p.name = $2 AND t.state = 'active' AND NOT t.is_cleaning
			  AND t.written_bytes + $1 <= t.capacity_bytes
			ORDER BY t.written_bytes ASC, t.id ASC LIMIT 1`, size, pool).
			Scan(&t.ID, &t.Barcode, &t.CapacityBytes, &t.WrittenBytes)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("no active tape left: %w", ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	return t, nil
}

func setArchiveAssigned(db *sql.DB, reqID, tapeID int64) error {
	_, err := db.Exec(`UPDATE archive_requests SET state='assigned', tape_id=$2, assigned_at=now(), updated_at=now() WHERE id=$1`, reqID, tapeID)
	return err
}

func setArchivePending(db *sql.DB, reqID int64) error {
	_, err := db.Exec(`UPDATE archive_requests SET state='pending', tape_id=NULL, assigned_at=NULL, updated_at=now() WHERE id=$1`, reqID)
	return err
}

func markArchiveWritten(db *sql.DB, reqID int64, bill bool) error {
	if !bill {
		_, err := db.Exec(`UPDATE archive_requests SET state='written', written_at=now(), updated_at=now()
			WHERE id=$1 AND state <> 'written'`, reqID)
		return err
	}
	return withTx(db, func(tx *sql.Tx) error {
		return markArchiveWrittenTx(tx, reqID, true)
	})
}

func markArchiveWrittenTx(tx *sql.Tx, reqID int64, bill bool) error {
	res, err := tx.Exec(`UPDATE archive_requests SET state='written', written_at=now(), updated_at=now()
		WHERE id=$1 AND state <> 'written'`, reqID)
	if err != nil {
		return err
	}
	if !bill {
		return nil
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		return recordArchiveRequestUsage(tx, time.Now(), reqID)
	}
	return nil
}

func failArchive(db *sql.DB, reqID int64, msg string) error {
	_, err := db.Exec(`UPDATE archive_requests SET state='failed', error=$2, updated_at=now() WHERE id=$1`, reqID, msg)
	if err != nil {
		logf(slog.LevelError, "worker: archive request %d FAILED: %s (recording failure also FAILED: %v)", reqID, msg, err)
		return err
	}
	logf(slog.LevelError, "worker: archive request %d FAILED: %s", reqID, msg)
	return nil
}

func markTapeFull(db *sql.DB, tapeID int64) error {
	_, err := db.Exec(`UPDATE tapes SET state='full', updated_at=now() WHERE id=$1`, tapeID)
	return err
}

func markTapeRetired(db *sql.DB, tapeID int64) error {
	_, err := db.Exec(`UPDATE tapes SET state='retired', updated_at=now() WHERE id=$1`, tapeID)
	return err
}
