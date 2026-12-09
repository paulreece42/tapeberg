// Repack: rewrite tapes whose dead (deleted-object) share meets the
// threshold onto fresher media, one live file at a time, never freeing
// a suspect tape.

package main

import (
	"database/sql"
	"fmt"
	"log/slog"
	"path/filepath"
)

// repackPass rewrites tapes whose dead (deleted-object) share meets
// TAPEBERG_REPACK_THRESHOLD (default 50%): every live file is read
// from the source tape (sha-verified against the catalog), written to
// another tape in the pool, and its placement row moved; the emptied
// source is marked 'retired' (pickTape ignores it — erase and 'tape reuse'
// to reuse the media). Any read/verify failure aborts that tape's
// repack and leaves it untouched — a suspect tape is never freed.
func repackPass(db *sql.DB, cfg Config, ch Changer) error {
	if cfg.RepackThreshold <= 0 {
		return nil
	}
	cands, err := repackCandidates(db, cfg.Pool, cfg.RepackThreshold)
	if err != nil {
		return err
	}
	for _, src := range cands {
		files, err := liveTapeFiles(db, src.ID)
		if err != nil {
			return err
		}
		if len(files) == 0 {
			if err := markTapeRetired(db, src.ID); err != nil {
				return err
			}
			logf(slog.LevelInfo, "worker: repack — %s is 100%% dead (%d bytes); retired", src.Barcode, src.Written)
			continue
		}
		logf(slog.LevelInfo, "worker: repack — %s is %d%% dead (%d of %d bytes); moving %d live file(s)",
			src.Barcode, src.Dead*100/src.Written, src.Dead, src.Written, len(files))
		if err := ch.Load(src.Barcode); err != nil {
			logf(slog.LevelWarn, "worker: repack — cannot load %s: %v (left as-is)", src.Barcode, err)
			continue
		}
		aborted := false
		for i, f := range files {
			tmp := filepath.Join(cfg.cache().Workspace(), fmt.Sprintf("repack-%d", f.TapeFileID))
			// repackOneFile loads the TARGET tape to write the copy, so the
			// drive no longer holds the source. Reload it before every read
			// after the first, or file 2+ is read from the target tape at the
			// source's file position: a false checksum mismatch (the tape is
			// then logged SUSPECT and left half-moved) or, with no sha on
			// record, the wrong bytes re-archived.
			if i > 0 {
				if err := ch.Load(src.Barcode); err != nil {
					logf(slog.LevelWarn, "worker: repack — cannot reload %s for file %d: %v (tape left as-is)", src.Barcode, f.PhysicalFile, err)
					aborted = true
					break
				}
			}
			sha, rerr := readTapeFile(cfg.Drive, f.PhysicalFile, tmp)
			if rerr != nil {
				logf(slog.LevelWarn, "worker: repack — %s file %d read failed: %v (tape left as-is)", src.Barcode, f.PhysicalFile, rerr)
				aborted = true
				break
			}
			if f.Sha256 != "" && sha != f.Sha256 {
				logf(slog.LevelWarn, "worker: repack — %s file %d checksum mismatch: got %s, expected %s (tape SUSPECT, left as-is)",
					src.Barcode, f.PhysicalFile, sha, f.Sha256)
				aborted = true
				break
			}
			logf(slog.LevelInfo, "worker: repack — %s file %d: copying %d bytes", src.Barcode, f.PhysicalFile, f.Size)
			if err := repackOneFile(db, cfg, ch, src.ID, src.Barcode, &f, tmp); err != nil {
				logf(slog.LevelWarn, "worker: repack — %s file %d: %v (tape left as-is)", src.Barcode, f.PhysicalFile, err)
				aborted = true
				break
			}
			_ = removeScratchLogged(tmp, "repack copy")
		}
		if aborted {
			unloadLogged(ch, "aborted repack")
			continue
		}
		if err := markTapeRetired(db, src.ID); err != nil {
			return err
		}
		if err := ch.Unload(); err != nil {
			return err
		}
		logf(slog.LevelInfo, "worker: repack — %s retired (%d bytes reclaimed; erase + 'tapeberg tape reuse %s' to reuse)", src.Barcode, src.Dead, src.Barcode)
	}
	return nil
}

// repackOneFile re-archives one live file onto another tape and moves
// its placement row. RAIT shards pick targets through pickShardTarget
// so a repacked shard never lands on a sibling shard's tape.
func repackOneFile(db *sql.DB, cfg Config, ch Changer, srcTape int64, srcBarcode string, f *LiveTapeFile, tmp string) error {
	for try := 0; try < 8; try++ {
		var tape *Tape
		var err error
		if f.ShardNumber >= 0 {
			tape, err = pickShardTarget(db, cfg.Pool, f.Size, []int64{srcTape}, f.ObjectID, f.PartNumber)
		} else {
			tape, err = pickTapeExcluding(db, cfg.Pool, f.Size, srcTape, cfg.TapeFullFloorPct)
		}
		if err != nil {
			return err
		}
		if err := ch.Load(tape.Barcode); err != nil {
			return err
		}
		archiveID, err := nextArchiveID(db, tape.ID)
		if err != nil {
			return err
		}
		logf(slog.LevelInfo, "worker: repack — %s file %d → tape %s", srcBarcode, f.PhysicalFile, tape.Barcode)
		physical, werr := writeTapeFile(cfg.Drive, tmp)
		if werr == ErrTapeFull {
			if err := markTapeFull(db, tape.ID); err != nil {
				return err
			}
			continue // target filled mid-write; overwrite the partial next round
		}
		if werr != nil {
			return werr
		}
		if err := moveTapeFile(db, f.TapeFileID, tape.ID, f.ObjectID, f.PartNumber, f.ShardNumber, archiveID, physical, f.Size); err != nil {
			return err
		}
		if err := addTapeWritten(db, tape.ID, f.Size); err != nil {
			return err
		}
		return nil
	}
	return fmt.Errorf("ran out of target tapes")
}
