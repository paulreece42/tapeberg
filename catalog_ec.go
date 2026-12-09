// Erasure coding policy and shard placements: the pool-level policy,
// the per-object frozen copy, and shard tape files + verifiers.

package main

import (
	"database/sql"
	"errors"
	"fmt"

	"github.com/lib/pq"
)

// poolEC reports the pool's EC policy (nil = no erasure coding).
func poolEC(db *sql.DB, pool string) (*ECConfig, error) {
	var k, m sql.NullInt64
	err := db.QueryRow(`SELECT ec_k, ec_m FROM tape_pools WHERE name = $1`, pool).Scan(&k, &m)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("pool %q: %w", pool, ErrNotFound)
	}
	if err != nil || !k.Valid || !m.Valid {
		return nil, err
	}
	return &ECConfig{K: int(k.Int64), M: int(m.Int64)}, nil
}

// setPoolEC sets (or clears, k=0) a pool's EC policy.
func setPoolEC(db *sql.DB, pool string, k, m int) error {
	var res sql.Result
	var err error
	if k == 0 {
		res, err = db.Exec(`UPDATE tape_pools SET ec_k = NULL, ec_m = NULL WHERE name = $1`, pool)
	} else {
		res, err = db.Exec(`UPDATE tape_pools SET ec_k = $2, ec_m = $3 WHERE name = $1`, pool, k, m)
	}
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("pool %q: %w", pool, ErrNotFound)
	}
	return nil
}

// objectEC is the EC policy frozen on the object at archive time.
func objectEC(db *sql.DB, objectID int64) (*ECConfig, error) {
	var k, m sql.NullInt64
	err := db.QueryRow(`SELECT ec_k, ec_m FROM objects WHERE id = $1`, objectID).Scan(&k, &m)
	if err != nil || !k.Valid || !m.Valid {
		return nil, err
	}
	return &ECConfig{K: int(k.Int64), M: int(m.Int64)}, nil
}

func setObjectEC(db *sql.DB, objectID int64, k, m int) error {
	_, err := db.Exec(`UPDATE objects SET ec_k = $2, ec_m = $3 WHERE id = $1`, objectID, k, m)
	return err
}

// insertShardTapeFile records a shard placement (like insertTapeFile
// plus the shard number).
func insertShardTapeFile(db *sql.DB, tapeID, objectID, partNumber, shardNumber, archiveID, physicalFile, size int64) error {
	_, err := db.Exec(`INSERT INTO tape_files
		(tape_id, object_id, part_number, shard_number, archive_id, physical_file, size_bytes)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		tapeID, objectID, partNumber, shardNumber, archiveID, physicalFile, size)
	return err
}

func insertShardVerifier(db *sql.DB, objectID, part, shard int64, size int64, sha string) error {
	_, err := db.Exec(`INSERT INTO object_shards
		(object_id, part_number, shard_number, size_bytes, sha256) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (object_id, part_number, shard_number) DO NOTHING`,
		objectID, part, shard, size, sha)
	return err
}

// shardPlacements lists a part's shard placements, shard order.
func shardPlacements(db *sql.DB, objectID, partNumber int64) ([]ShardPlacement, error) {
	rows, err := db.Query(`
		SELECT tf.tape_id, t.barcode, tf.physical_file, tf.size_bytes,
		       tf.shard_number, os.sha256
		FROM tape_files tf
		JOIN tapes t ON t.id = tf.tape_id
		JOIN object_shards os
		  ON os.object_id = tf.object_id AND os.part_number = tf.part_number
		 AND os.shard_number = tf.shard_number
		WHERE tf.object_id = $1 AND tf.part_number = $2 AND tf.shard_number IS NOT NULL
		ORDER BY tf.shard_number`, objectID, partNumber)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ShardPlacement
	for rows.Next() {
		var p ShardPlacement
		if err := rows.Scan(&p.TapeID, &p.Barcode, &p.PhysicalFile, &p.Size, &p.ShardNumber, &p.SHA256); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// pickShardTarget chooses a tape for one shard: it must not be a tape
// already picked for this stripe NOR one already holding a sibling
// shard of the same object-part (two shards of one file on one tape
// would halve RAIT's survivability).
func pickShardTarget(db *sql.DB, pool string, size int64, exclude []int64, objectID, partNumber int64) (*Tape, error) {
	q := `SELECT t.id, t.barcode, t.capacity_bytes, t.written_bytes
		FROM tapes t JOIN tape_pools p ON p.id = t.pool_id
		WHERE p.name = $2 AND t.state = 'active' AND NOT t.is_cleaning
		  AND t.written_bytes + $1 <= t.capacity_bytes
		  AND t.id <> ALL($3::bigint[])
		  AND t.id NOT IN (
		    SELECT tape_id FROM tape_files
		    WHERE object_id = $4 AND part_number = $5 AND shard_number IS NOT NULL)
		ORDER BY t.written_bytes DESC, t.id ASC LIMIT 1`
	t := &Tape{}
	err := db.QueryRow(q, size, pool, pq.Array(exclude), objectID, partNumber).
		Scan(&t.ID, &t.Barcode, &t.CapacityBytes, &t.WrittenBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("no distinct active tape in pool %q fits a %d-byte shard: %w", pool, size, ErrNotFound)
	}
	return t, err
}
