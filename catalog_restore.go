// The restore queue: Glacier-style retrieve requests, placement-based
// pool routing, and the request lifecycle the worker drives.

package main

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// activeRetrieve reports the newest non-terminal restore request for an
// object, so HEAD/GET can surface x-amz-restore state.
func activeRetrieve(db *sql.DB, objectID int64) (state string, expires time.Time, found bool, err error) {
	var exp sql.NullTime
	err = db.QueryRow(`
		SELECT state, expires_at FROM retrieve_requests
		WHERE object_id = $1 AND state IN ('pending','waiting_for_media','restoring','restored')
		ORDER BY id DESC LIMIT 1`, objectID).Scan(&state, &exp)
	if errors.Is(err, sql.ErrNoRows) {
		return "", time.Time{}, false, nil
	}
	if err != nil {
		return "", time.Time{}, false, err
	}
	if exp.Valid {
		expires = exp.Time
	}
	return state, expires, true, nil
}

// ---- restore queue ----

// createRetrieveRequest queues a restore and returns the pool it was
// queued in. The pool comes from where the object's bytes actually are
// (placementPool) — only the worker serving that pool has a library
// holding those tapes. The caller's pool (the bucket's binding for S3,
// TAPEBERG_POOL for the CLI) is just the fallback for an object with
// nothing on tape yet. Trusting the caller's pool sent restores to the
// wrong worker: a bucket rebound after archiving, or a CLI ingest made
// with a different TAPEBERG_POOL, queued the request in a pool whose
// library has never seen the tape.
func createRetrieveRequest(db *sql.DB, objectID int64, days int, fallbackPool string) (string, error) {
	pool, err := placementPool(db, objectID)
	if err != nil {
		return "", err
	}
	if pool == "" {
		pool = fallbackPool
	}
	_, err = db.Exec(`INSERT INTO retrieve_requests (object_id, pin_days, pool) VALUES ($1, $2, $3)`, objectID, days, pool)
	return pool, err
}

// placementPool reports the pool of the tapes holding an object's bytes
// (every part and shard), or "" when nothing of it is on tape yet. An
// object spread over several pools is an error: a restore is drained by
// one worker, and one worker drives one library.
func placementPool(db *sql.DB, objectID int64) (string, error) {
	rows, err := db.Query(`
		SELECT DISTINCT p.name
		FROM tape_files tf
		JOIN tapes t ON t.id = tf.tape_id
		JOIN tape_pools p ON p.id = t.pool_id
		WHERE tf.object_id = $1
		ORDER BY 1`, objectID)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var pools []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return "", err
		}
		pools = append(pools, p)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	switch len(pools) {
	case 0:
		return "", nil
	case 1:
		return pools[0], nil
	default:
		return "", fmt.Errorf("object %d has tape placements in pools %v: %w", objectID, pools, errSpansPools)
	}
}

// setRetrievePool moves a pending restore to another pool's queue.
func setRetrievePool(db *sql.DB, reqID int64, pool string) error {
	_, err := db.Exec(`UPDATE retrieve_requests SET pool = $2, updated_at = now()
		WHERE id = $1 AND state = 'pending'`, reqID, pool)
	return err
}

func pendingRetrieves(db *sql.DB, pool string) ([]RetrieveReq, error) {
	rows, err := db.Query(`
		SELECT r.id, r.object_id, o.key, COALESCE(o.sha256, ''), r.pin_days, o.size_bytes
		FROM retrieve_requests r JOIN objects o ON o.id = r.object_id
		WHERE r.state = 'pending' AND r.pool = $1 ORDER BY r.requested_at`, pool)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RetrieveReq
	for rows.Next() {
		var r RetrieveReq
		if err := rows.Scan(&r.ID, &r.ObjectID, &r.Key, &r.SHA256, &r.PinDays, &r.ObjectSize); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func objectTapeFile(db *sql.DB, objectID int64) (*TapeFileLoc, error) {
	t := &TapeFileLoc{}
	err := db.QueryRow(`
		SELECT tf.tape_id, t.barcode, tf.archive_id, tf.physical_file
		FROM tape_files tf JOIN tapes t ON t.id = tf.tape_id
		WHERE tf.object_id = $1 ORDER BY tf.written_at DESC LIMIT 1`, objectID).
		Scan(&t.TapeID, &t.Barcode, &t.ArchiveID, &t.PhysicalFile)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("object %d has no tape placement: %w", objectID, ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	return t, nil
}

func setRetrieveState(db *sql.DB, reqID int64, state string) error {
	// assigned_at marks the transition INTO an in-flight state; the
	// worker's stale-job reaper keys off it (issue #33). Going back to
	// pending (or serving a terminal state) clears it.
	_, err := db.Exec(`UPDATE retrieve_requests SET state=$2, assigned_at=CASE WHEN $2='restoring' THEN now() ELSE NULL END, updated_at=now() WHERE id=$1`, reqID, state)
	return err
}

func failRetrieve(db *sql.DB, reqID int64, msg string, bill bool) error {
	logf(slog.LevelError, "worker: restore request %d FAILED: %s", reqID, msg)
	if !bill {
		_, err := db.Exec(`UPDATE retrieve_requests SET state='failed', error=$2, updated_at=now() WHERE id=$1`, reqID, msg)
		if err != nil {
			logf(slog.LevelError, "worker: restore request %d: recording failure also FAILED: %v", reqID, err)
		}
		return err
	}
	err := withTx(db, func(tx *sql.Tx) error {
		res, err := tx.Exec(`UPDATE retrieve_requests SET state='failed', error=$2, updated_at=now() WHERE id=$1`, reqID, msg)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n > 0 {
			return recordRestoreUsage(tx, time.Now(), reqID, usageDelta{RestoreFailed: 1})
		}
		return nil
	})
	if err != nil {
		logf(slog.LevelError, "worker: restore request %d: recording failure also FAILED: %v", reqID, err)
	}
	return err
}

func restoreComplete(db *sql.DB, reqID int64, expires time.Time, bytesRestored int64, bill bool) error {
	if !bill {
		_, err := db.Exec(`
			UPDATE retrieve_requests
			SET state='restored', restored_at=now(), expires_at=$2, updated_at=now()
			WHERE id=$1`, reqID, expires)
		return err
	}
	return withTx(db, func(tx *sql.Tx) error {
		res, err := tx.Exec(`
			UPDATE retrieve_requests
			SET state='restored', restored_at=now(), expires_at=$2, updated_at=now()
			WHERE id=$1`, reqID, expires)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n > 0 {
			return recordRestoreUsage(tx, time.Now(), reqID, usageDelta{
				BytesRestored: bytesRestored, RestoreSuccessful: 1,
			})
		}
		return nil
	})
}

// expiredRestores lists pinned restores whose time is up, in this
// rig's pool only (pool-scoped workers must not expire another
// rig's pins).
func expiredRestores(db *sql.DB, pool string) ([]ExpiredRow, error) {
	rows, err := db.Query(`
		SELECT r.id, r.object_id, COALESCE(o.disk_path,'')
		FROM retrieve_requests r JOIN objects o ON o.id = r.object_id
		WHERE r.state = 'restored' AND r.expires_at < now() AND r.pool = $1
		  AND (o.disk_path IS NOT NULL OR EXISTS (
		    SELECT 1 FROM object_parts op
		    WHERE op.object_id = o.id AND op.disk_path IS NOT NULL))`, pool)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ExpiredRow
	for rows.Next() {
		var e ExpiredRow
		if err := rows.Scan(&e.ReqID, &e.ObjectID, &e.DiskPath); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func markRetrieveExpired(db *sql.DB, reqID int64) error {
	_, err := db.Exec(`UPDATE retrieve_requests SET state='expired', updated_at=now() WHERE id=$1`, reqID)
	return err
}
