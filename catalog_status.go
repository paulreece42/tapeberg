// The status command: storage-class/state counters, per-pool capacity
// aggregates, and the per-tape fill section.

package main

import (
	"database/sql"
	"fmt"
)

// ---- status ----

func printStatus(db *sql.DB) error {
	report := func(title, q string) error {
		rows, err := db.Query(q)
		if err != nil {
			return err
		}
		defer rows.Close()
		fmt.Println(title)
		for rows.Next() {
			var a string
			var b int64
			if err := rows.Scan(&a, &b); err != nil {
				return err
			}
			fmt.Printf("  %-16s %d\n", a+":", b)
		}
		return rows.Err()
	}
	if err := report("objects by storage class:", `SELECT storage_class, count(*) FROM objects GROUP BY 1 ORDER BY 1`); err != nil {
		return err
	}
	if err := report("tapes by state:", `SELECT state, count(*) FROM tapes GROUP BY 1 ORDER BY 1`); err != nil {
		return err
	}
	if err := printPoolCapacity(db); err != nil {
		return err
	}
	if err := report("archive requests:", `SELECT state, count(*) FROM archive_requests GROUP BY 1 ORDER BY 1`); err != nil {
		return err
	}
	if err := report("retrieve requests:", `SELECT state, count(*) FROM retrieve_requests GROUP BY 1 ORDER BY 1`); err != nil {
		return err
	}
	fmt.Println("tape fill:")
	// Pool first, right after the barcode: a tape's pool decides which
	// worker may load it, and two pools can hold same-purpose barcodes —
	// so a fill line without the pool is ambiguous (issue #116).
	// Live bytes give the dead-space fraction: the number that says
	// whether repack is worth running on that cartridge (issue #117).
	rows, err := db.Query(`
		SELECT t.barcode, p.name, t.state, t.written_bytes, t.capacity_bytes, count(tf.id),
		       COALESCE(sum(tf.size_bytes) FILTER (WHERE o.deleted_at IS NULL), 0)
		FROM tapes t
		JOIN tape_pools p ON p.id = t.pool_id
		LEFT JOIN tape_files tf ON tf.tape_id = t.id
		LEFT JOIN objects o ON o.id = tf.object_id
		GROUP BY t.id, p.name ORDER BY p.name, t.barcode`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var bc, pool, st string
		var wb, cb, files, live int64
		if err := rows.Scan(&bc, &pool, &st, &wb, &cb, &files, &live); err != nil {
			return err
		}
		if wb > 0 && live < wb {
			fmt.Printf("  %-10s %-9s %-7s %8d/%d bytes, %d files, %d%% dead\n", bc, pool, st, wb, cb, files, (wb-live)*100/wb)
		} else {
			fmt.Printf("  %-10s %-9s %-7s %8d/%d bytes, %d files\n", bc, pool, st, wb, cb, files)
		}
	}
	return rows.Err()
}

// printPoolCapacity prints one aggregate line per pool: written vs
// capacity, live vs dead bytes, and the writable headroom left before
// new writes need another tape. Written bytes are EOM-authoritative;
// live bytes sum the placements of non-deleted objects (the same
// filter listTapes uses), so dead = written - live is the space
// deleted objects still occupy on media. Free counts active,
// non-cleaning tapes only: full/retired tapes never receive writes,
// so their remaining capacity is not headroom (issue #117).
func printPoolCapacity(db *sql.DB) error {
	rows, err := db.Query(`
		SELECT p.name,
		       count(t.id),
		       COALESCE(sum(t.written_bytes), 0),
		       COALESCE(sum(t.capacity_bytes), 0),
		       COALESCE(sum(tf.size_bytes) FILTER (WHERE o.deleted_at IS NULL), 0),
		       COALESCE(sum(t.capacity_bytes - t.written_bytes)
		         FILTER (WHERE t.state = 'active' AND NOT t.is_cleaning), 0)
		FROM tape_pools p
		JOIN tapes t ON t.pool_id = p.id AND NOT t.is_cleaning
		LEFT JOIN tape_files tf ON tf.tape_id = t.id
		LEFT JOIN objects o ON o.id = tf.object_id
		GROUP BY p.name ORDER BY p.name`)
	if err != nil {
		return err
	}
	defer rows.Close()
	type poolRow struct {
		name                            string
		tapes, written, cap, live, free int64
	}
	var pools []poolRow
	for rows.Next() {
		var p poolRow
		if err := rows.Scan(&p.name, &p.tapes, &p.written, &p.cap, &p.live, &p.free); err != nil {
			return err
		}
		pools = append(pools, p)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(pools) == 0 {
		return nil
	}
	fmt.Println("pools:")
	for _, p := range pools {
		dead := p.written - p.live
		if dead < 0 {
			dead = 0
		}
		var deadPct string
		if p.written > 0 {
			deadPct = fmt.Sprintf(" (%d%%)", dead*100/p.written)
		}
		fmt.Printf("  %-10s %d tape(s)  %s written / %s capacity  %s live  %s dead%s  %s free\n",
			p.name, p.tapes, humanBytes(p.written), humanBytes(p.cap),
			humanBytes(p.live), humanBytes(dead), deadPct, humanBytes(p.free))
	}
	return nil
}
