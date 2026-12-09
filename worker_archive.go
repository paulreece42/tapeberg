// The archive half of the worker pass: drain pending archive requests
// oldest-first, batching consecutive same-tape writes into one tape
// session behind CTA-style flush barriers.

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
)

func archiveOne(db *sql.DB, cfg Config, ch Changer, req *ArchiveReq, sess *tapeWriteSession, batch *archiveBatch) error {
	if sess == nil {
		sess = &tapeWriteSession{}
	}
	ownBatch := false
	if batch == nil {
		batch = newArchiveBatch(db, cfg, sess)
		ownBatch = true
	}
	// RAIT: pools with an EC policy stripe every object/part across
	// k+m distinct tapes instead of writing one whole-file copy.
	if ec, err := poolEC(db, cfg.Pool); err != nil {
		return err
	} else if ec != nil {
		// EC has its own per-shard write/unload path; flush and release
		// the normal session before it touches the drive.
		if err := batch.flush(); err != nil {
			return err
		}
		sess.release(ch)
		return ecArchive(db, cfg, ch, req, ec)
	}
	for try := 0; try < 8; try++ {
		tape, err := pickTape(db, cfg.Pool, req.Size, cfg.TapeFullFloorPct)
		if err != nil {
			// Out of tape space: leave pending for a future pass with
			// more media instead of failing permanently (issue #40).
			if errors.Is(err, ErrNotFound) {
				return errArchiveWaiting
			}
			return failArchive(db, req.ID, err.Error())
		}
		// A session belongs to one tape. Flush and close the data fd
		// before the changer switches media; Load() itself is
		// idempotent, so a same-tape next file does not need a load.
		if sess.active() && sess.barcode != tape.Barcode {
			if err := batch.flush(); err != nil {
				batch.abort()
				sess.release(ch)
				return err
			}
			if err := sess.close(); err != nil {
				fer := failArchive(db, req.ID, err.Error())
				sess.release(ch)
				if fer != nil {
					return fer
				}
				return nil
			}
		}
		if !sess.active() {
			logf(slog.LevelInfo, "worker: loading tape %s for %s", tape.Barcode, archiveLogLabel(req))
			if err := ch.Load(tape.Barcode); err != nil {
				fer := failArchive(db, req.ID, fmt.Sprintf("load %s: %v", tape.Barcode, err))
				sess.release(ch)
				if fer != nil {
					return fer
				}
				return nil
			}
			if err := sess.start(cfg.Drive, tape.Barcode); err != nil {
				fer := failArchive(db, req.ID, err.Error())
				sess.release(ch)
				if fer != nil {
					return fer
				}
				return nil
			}
		}
		if err := setArchiveAssigned(db, req.ID, tape.ID); err != nil {
			return err
		}
		logf(slog.LevelInfo, "worker: archiving %s (%d bytes) on tape %s", archiveLogLabel(req), req.Size, tape.Barcode)
		var physical int64
		var werr error
		src, cerr := cfg.cacheForLocator(req.DiskPath).Get(context.Background(), req.DiskPath)
		if cerr != nil {
			logf(slog.LevelError, "worker: cache read %s FAILED (%s): %v", req.Key, req.DiskPath, cerr)
			werr = cerr
		} else {
			logf(slog.LevelDebug, "worker: writing %s to tape %s", archiveLogLabel(req), tape.Barcode)
			physical, werr = sess.write(src)
			if cerr := src.Close(); cerr != nil {
				logf(slog.LevelWarn, "worker: cache read close FAILED for %s: %v", req.Key, cerr)
			}
		}
		if werr == ErrTapeFull {
			// Salvage files already written to this tape before the
			// failed one; their catalog entries are still uncommitted.
			if ferr := batch.flush(); ferr != nil {
				batch.abort()
				sess.release(ch)
				return ferr
			}
			sess.release(ch)
			if err := markTapeFull(db, tape.ID); err != nil {
				return err
			}
			if err := setArchivePending(db, req.ID); err != nil {
				return err
			}
			logf(slog.LevelWarn, "worker: %s hit EOM mid-%s — tape full, retrying elsewhere", tape.Barcode, req.Key)
			continue
		}
		if werr != nil {
			// Flush prior writes before abandoning the session; if the
			// barrier fails, abort them back to the pending queue.
			if ferr := batch.flush(); ferr != nil {
				batch.abort()
				sess.release(ch)
				return ferr
			}
			sess.release(ch)
			fer := failArchive(db, req.ID, werr.Error())
			if fer != nil {
				return fer
			}
			return nil // request terminal; drain continues with the next
		}
		batch.add(pendingArchive{req: *req, tape: tape, physical: physical})
		logf(slog.LevelInfo, "worker: tape %s: wrote %s at physical %d (%d bytes; awaiting flush)",
			tape.Barcode, archiveLogLabel(req), physical, req.Size)
		if ownBatch {
			return batch.flush()
		}
		return nil
	}
	return failArchive(db, req.ID, "ran out of tapes that could fit the object"+partSuffix(req.PartNumber))
}

func newArchiveBatch(db *sql.DB, cfg Config, sess *tapeWriteSession) *archiveBatch {
	b := &archiveBatch{}
	b.flushFn = func() error {
		if sess == nil || !sess.active() {
			return fmt.Errorf("cannot flush archive batch: tape session is not open")
		}
		dirty := sess.dirty
		if err := sess.flush(); err != nil {
			return err
		}
		if dirty {
			logf(slog.LevelInfo, "worker: %s: flushed %d file(s) (%d bytes)", sess.barcode, len(b.pending), b.bytes)
		}
		return nil
	}
	b.finalizeFn = func(p pendingArchive) error {
		return finalizeArchive(db, cfg, p)
	}
	b.abortFn = func(p pendingArchive) error {
		return setArchivePending(db, p.req.ID)
	}
	return b
}

// finalizeArchive performs the catalog/cache half of an archive write.
// It runs only after the batch's MTWEOF 0 barrier, so a crash before the
// barrier leaves the cache file and pending request intact and the tape
// placement unrecorded.
func finalizeArchive(db *sql.DB, cfg Config, p pendingArchive) error {
	req := p.req
	var archiveID int64
	superseded := false
	// All catalog writes for this placement commit atomically, so a
	// mid-finalize error cannot leave a tape_files row without the
	// matching request/cache transitions. The flush barrier has
	// already made the tape bytes durable.
	err := withTx(db, func(tx *sql.Tx) error {
		// Issue #38: the part may have been RE-UPLOADED while we
		// streamed it (or while it waited for the batch flush). Its
		// replacement ran insertPartTx, which deleted this request and
		// re-queued the new bytes — cataloging our tape copy would
		// claim placement for bytes the catalog no longer vouches for.
		var live int
		if err := tx.QueryRow(`SELECT count(*) FROM archive_requests
			WHERE id=$1 AND state='assigned' AND tape_id=$2`, req.ID, p.tape.ID).Scan(&live); err != nil {
			return err
		}
		var curPath string
		if err := tx.QueryRow(`SELECT COALESCE(disk_path,'') FROM object_parts
			WHERE object_id=$1 AND part_number=$2`, req.ObjectID, req.PartNumber).Scan(&curPath); err != nil && !errors.Is(err, sql.ErrNoRows) {
			logf(slog.LevelWarn, "worker: archive %s part %d: cache locator lookup FAILED: %v", req.Key, req.PartNumber, err)
		}
		if live == 0 || (curPath != "" && curPath != req.DiskPath) {
			superseded = true
			return markArchiveWrittenTx(tx, req.ID, false)
		}
		if err := tx.QueryRow(`SELECT COALESCE(MAX(archive_id),0)+1 FROM tape_files
			WHERE tape_id=$1`, p.tape.ID).Scan(&archiveID); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO tape_files
			(tape_id, object_id, part_number, archive_id, physical_file, size_bytes)
			VALUES ($1, $2, $3, $4, $5, $6)`,
			p.tape.ID, req.ObjectID, int64(req.PartNumber), archiveID, p.physical, req.Size); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE tapes SET written_bytes = written_bytes + $2, updated_at=now()
			WHERE id=$1`, p.tape.ID, req.Size); err != nil {
			return err
		}
		if err := markArchiveWrittenTx(tx, req.ID, cfg.Billing); err != nil {
			return err
		}
		// The part left the cache — its catalog path must go with it,
		// or the read layer would try the deleted file. Only when it
		// still points at OUR bytes: a part re-uploaded mid-write
		// replaced the row's path with its own temp file (issue #38);
		// clearing blindly would erase the NEW upload's live path.
		if curPath == "" || curPath == req.DiskPath {
			if _, err := tx.Exec(`UPDATE object_parts SET disk_path = NULLIF($3,'')
				WHERE object_id=$1 AND part_number=$2`, req.ObjectID, req.PartNumber, ""); err != nil {
				return err
			}
		}
		// GLACIER only once every part of the object is on tape — a
		// multipart upload may still be streaming parts.
		var pend int
		if err := tx.QueryRow(`SELECT count(*) FROM archive_requests
			WHERE object_id=$1 AND state IN ('pending','assigned')`, req.ObjectID).Scan(&pend); err != nil {
			return err
		}
		if pend == 0 {
			if _, err := tx.Exec(`UPDATE objects SET storage_class='GLACIER', disk_path=NULL
				WHERE id=$1`, req.ObjectID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if superseded {
		logf(slog.LevelWarn, "worker: %s part %d superseded mid-write (re-uploaded) — its tape copy becomes dead space", req.Key, req.PartNumber)
		_ = deleteCacheLogged(context.Background(), cfg.cacheForLocator(req.DiskPath), req.DiskPath, "superseded archive "+req.Key)
		return nil
	}
	_ = deleteCacheLogged(context.Background(), cfg.cacheForLocator(req.DiskPath), req.DiskPath, "archived "+req.Key)
	mp, _ := isMultipart(db, req.ObjectID)
	if mp {
		logf(slog.LevelInfo, "worker: %s part %d → %s (archive_id %d)", req.Key, req.PartNumber, p.tape.Barcode, archiveID)
	} else {
		logf(slog.LevelInfo, "worker: %s → %s (archive_id %d)", req.Key, p.tape.Barcode, archiveID)
	}
	return nil
}

func archiveLogLabel(req *ArchiveReq) string {
	if req.PartNumber > 1 {
		return fmt.Sprintf("%s part %d", req.Key, req.PartNumber)
	}
	return req.Key
}

func partSuffix(part int) string {
	if part > 1 {
		return fmt.Sprintf(" (part %d)", part)
	}
	return ""
}
