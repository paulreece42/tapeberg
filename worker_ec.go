// Erasure-coded archive and restore passes: stripe one object/part
// across k+m tapes (parallel across drives when available), and read
// k surviving shards back, reconstructing missing ones from parity.

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
)

// ---------- erasure coding (RAIT) ----------

// ecDrives returns the drives available for parallel shard I/O.
func ecDrives(cfg Config) []string {
	if len(cfg.Drives) > 0 {
		return cfg.Drives
	}
	return []string{cfg.Drive}
}

// ecArchive stripes one buffered object/part across k+m distinct
// tapes (one shard each). On a multi-drive robot the shard tapes are
// loaded into different DTEs and written in parallel — one stream per
// drive, RAIT-style; a single drive (or manual changer) falls back to
// sequential loads. EOM on a target marks that tape full and retries
// the shard on a fresh one. Catalog rows land per shard as it
// completes, so pickShardTarget's sibling exclusion stays honest.
func ecArchive(db *sql.DB, cfg Config, ch Changer, req *ArchiveReq, ec *ECConfig) error {
	logf(slog.LevelInfo, "worker: RAIT archiving %s (%d bytes) as %d+%d", archiveLogLabel(req), req.Size, ec.K, ec.M)
	srcPath, cleanup, err := cfg.cacheForLocator(req.DiskPath).LocalPath(context.Background(), req.DiskPath)
	if err != nil {
		return failArchive(db, req.ID, "ec source: "+err.Error())
	}
	defer cleanup()
	shards, err := ecEncodeFile(srcPath, ec.K, ec.M, cfg.cache().Workspace(),
		fmt.Sprintf("ec-%d-%d", req.ObjectID, req.PartNumber))
	if err != nil {
		return failArchive(db, req.ID, "ec encode: "+err.Error())
	}
	logf(slog.LevelInfo, "worker: RAIT encoded %s as %d+%d (%d shard(s))", archiveLogLabel(req), ec.K, ec.M, len(shards))
	defer func() {
		for _, s := range shards {
			_ = removeScratchLogged(s.Path, "EC shard cleanup")
		}
	}()

	drives := ecDrives(cfg)
	multi, haveMulti := ch.(MultiDriveChanger)
	parallel := haveMulti && len(drives) > 1
	// Never strand tapes in drives: every DTE the parallel path used,
	// and the drive the single-drive path may still hold, is released
	// when the pass ends — success or error alike. Between batches the
	// tapes stay mounted: LoadInto keeps each DTE occupied by the
	// right tape (no-op when it already is) and Load swaps lazily, so
	// per-batch unloading was pure churn (issue #106).
	usedDTEs := 0
	singleLoaded := false
	defer func() {
		for d := 0; d < usedDTEs; d++ {
			unloadDTELogged(multi, d, "EC archive cleanup")
		}
		if singleLoaded {
			unloadLogged(ch, "EC archive cleanup")
		}
	}()

	// One target tape per shard, all distinct, sibling-aware.
	// Exhaustion (out of tape space) leaves the request pending instead
	// of permanently failing it (issue #40).
	targets := make([]*Tape, len(shards))
	used := []int64{}
	for i := range shards {
		t, err := pickShardTarget(db, cfg.Pool, shards[i].Size, used, req.ObjectID, int64(req.PartNumber))
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return errArchiveWaiting
			}
			return failArchive(db, req.ID, fmt.Sprintf("ec stripe: %v", err))
		}
		used = append(used, t.ID)
		targets[i] = t
	}

	done := make([]bool, len(shards))
	for round := 0; round < 16; round++ {
		var batch []int
		for i := range shards {
			if !done[i] {
				batch = append(batch, i)
			}
		}
		if len(batch) == 0 {
			break
		}
		if parallel && len(batch) > len(drives) {
			batch = batch[:len(drives)]
		}
		// Single drive (or manual changer): one shard per round. The
		// load loop below drives ONE device, so loading all the batch's
		// tapes in a row leaves only the LAST one mounted — writing the
		// whole batch then puts every shard on that tape (the catalog
		// still claims k+m distinct tapes, so restores read blank tape
		// and fail the shard checksums). One at a time, the load before
		// each write actually mounts the tape being written.
		if !parallel {
			batch = batch[:1]
		}

		// Load this batch: one shard tape per drive.
		for j, i := range batch {
			logf(slog.LevelInfo, "worker: RAIT shard %d/%d for %s → tape %s", i+1, len(shards), archiveLogLabel(req), targets[i].Barcode)
			if parallel {
				if err := multi.LoadInto(targets[i].Barcode, j); err != nil {
					return failArchive(db, req.ID, "ec load "+targets[i].Barcode+": "+err.Error())
				}
				if j >= usedDTEs {
					usedDTEs = j + 1
				}
			} else if err := ch.Load(targets[i].Barcode); err != nil {
				return failArchive(db, req.ID, "ec load "+targets[i].Barcode+": "+err.Error())
			} else {
				singleLoaded = true
			}
		}

		// Write the shards, in parallel when each has its own drive.
		type result struct {
			physical int64
			err      error
		}
		results := make([]result, len(batch))
		if parallel {
			var wg sync.WaitGroup
			for j, i := range batch {
				wg.Add(1)
				go func(j, i int) {
					defer wg.Done()
					p, werr := writeTapeFile(drives[j], shards[i].Path)
					results[j] = result{physical: p, err: werr}
				}(j, i)
			}
			wg.Wait()
		} else {
			for j, i := range batch {
				p, werr := writeTapeFile(cfg.Drive, shards[i].Path)
				results[j] = result{physical: p, err: werr}
			}
		}

		// No unload here: the next batch's LoadInto/Load decides per
		// DTE whether a swap is needed, and the fail-safe above
		// releases everything when the pass ends.

		for j, i := range batch {
			switch results[j].err {
			case nil:
				archiveID, err := nextArchiveID(db, targets[i].ID)
				if err != nil {
					return err
				}
				if err := insertShardTapeFile(db, targets[i].ID, req.ObjectID,
					int64(req.PartNumber), int64(i), archiveID, results[j].physical, shards[i].Size); err != nil {
					return err
				}
				if err := insertShardVerifier(db, req.ObjectID, int64(req.PartNumber),
					int64(i), shards[i].Size, shards[i].SHA256); err != nil {
					return err
				}
				if err := addTapeWritten(db, targets[i].ID, shards[i].Size); err != nil {
					return err
				}
				done[i] = true
				logf(slog.LevelInfo, "worker: RAIT shard %d/%d for %s written to %s (physical %d)",
					i+1, len(shards), archiveLogLabel(req), targets[i].Barcode, results[j].physical)
			case ErrTapeFull:
				if err := markTapeFull(db, targets[i].ID); err != nil {
					logf(slog.LevelError, "worker: ec — marking %s full FAILED: %v", targets[i].Barcode, err)
				}
				logf(slog.LevelWarn, "worker: ec — %s hit EOM mid-shard; retrying elsewhere", targets[i].Barcode)
				nt, err := pickShardTarget(db, cfg.Pool, shards[i].Size, used, req.ObjectID, int64(req.PartNumber))
				if err != nil {
					return failArchive(db, req.ID, fmt.Sprintf("ec stripe: %v", err))
				}
				used = append(used, nt.ID)
				targets[i] = nt
			default:
				return failArchive(db, req.ID, fmt.Sprintf("ec write %s: %v", targets[i].Barcode, results[j].err))
			}
		}
	}
	for i := range done {
		if !done[i] {
			return failArchive(db, req.ID, "ec stripe: ran out of tapes for shards")
		}
	}

	// Freeze the policy on the object, then the usual archive tail.
	if err := setObjectEC(db, req.ObjectID, ec.K, ec.M); err != nil {
		return err
	}
	if err := markArchiveWritten(db, req.ID, cfg.Billing); err != nil {
		return err
	}
	if err := setPartDiskPath(db, req.ObjectID, req.PartNumber, ""); err != nil {
		return err
	}
	if pend, err := objectPendingParts(db, req.ObjectID); err != nil {
		return err
	} else if pend == 0 {
		if err := objectToGlacier(db, req.ObjectID); err != nil {
			return err
		}
	}
	_ = deleteCacheLogged(context.Background(), cfg.cacheForLocator(req.DiskPath), req.DiskPath, "EC archive "+req.Key)
	tapes := make([]string, 0, len(shards))
	for i, t := range targets {
		if i == 0 || t.Barcode != targets[i-1].Barcode {
			tapes = append(tapes, t.Barcode)
		}
	}
	if mp, _ := isMultipart(db, req.ObjectID); mp {
		logf(slog.LevelInfo, "worker: %s part %d → RAIT %d+%d across %s",
			req.Key, req.PartNumber, ec.K, ec.M, strings.Join(tapes, "+"))
	} else {
		logf(slog.LevelInfo, "worker: %s → RAIT %d+%d across %s", req.Key, ec.K, ec.M, strings.Join(tapes, "+"))
	}
	return nil
}

// ecRestorePart rebuilds one part of an EC object: it reads k of the
// surviving shard placements (parallel across drives when possible,
// each shard sha-verified against the catalog), reconstructs missing
// data shards from parity, and writes the exact original bytes to dst
// (wantSHA is the part's — or single object's — verifier).
func ecRestorePart(db *sql.DB, cfg Config, ch Changer, objectID, partNumber int64, ec *ECConfig, size int64, wantSHA, dst string) error {
	placements, err := shardPlacements(db, objectID, partNumber)
	if err != nil {
		return err
	}
	if len(placements) < ec.K {
		return fmt.Errorf("ec: only %d of %d shards placed (need %d)", len(placements), ec.K+ec.M, ec.K)
	}

	// Read plan: every surviving DATA shard, topped up with parity
	// shards until k readable shards are in hand.
	plan := make([]*ShardPlacement, 0, ec.K)
	for i := range placements { // data shards first (shard order)
		if placements[i].ShardNumber < int64(ec.K) {
			plan = append(plan, &placements[i])
		}
	}
	for i := range placements { // then parity as needed
		if len(plan) >= ec.K {
			break
		}
		if placements[i].ShardNumber >= int64(ec.K) {
			plan = append(plan, &placements[i])
		}
	}
	if len(plan) < ec.K {
		return fmt.Errorf("ec: only %d readable shards (need %d)", len(plan), ec.K)
	}

	// Read the plan sequentially — load, read, verify, unload. (The
	// WRITE side stripes in parallel across drives; reads are rarer
	// and this keeps the degraded path simple and obviously correct.)
	paths := make([]string, ec.K+ec.M)
	for i := range paths {
		paths[i] = ""
	}
	for _, p := range plan {
		tmp := fmt.Sprintf("%s/ecshard-%d-%d-%d", cfg.restoreCache().Workspace(), objectID, partNumber, p.ShardNumber)
		logf(slog.LevelInfo, "worker: RAIT object %d part %d: reading shard %d from %s (physical %d)",
			objectID, partNumber, p.ShardNumber, p.Barcode, p.PhysicalFile)
		if err := ch.Load(p.Barcode); err != nil {
			return err
		}
		sha, rerr := readTapeFile(cfg.Drive, p.PhysicalFile, tmp)
		if rerr != nil {
			_ = removeScratchLogged(tmp, "EC shard read")
			unloadLogged(ch, "EC shard read failure")
			return fmt.Errorf("ec shard %d read from %s: %w", p.ShardNumber, p.Barcode, rerr)
		}
		if sha != p.SHA256 {
			_ = removeScratchLogged(tmp, "EC shard checksum mismatch")
			unloadLogged(ch, "EC shard checksum mismatch")
			return fmt.Errorf("ec shard %d checksum mismatch: %s gave %s, expected %s",
				p.ShardNumber, p.Barcode, sha, p.SHA256)
		}
		paths[p.ShardNumber] = tmp
		logf(slog.LevelDebug, "worker: RAIT object %d part %d: shard %d verified", objectID, partNumber, p.ShardNumber)
	}
	unloadLogged(ch, "EC restore reads complete")
	defer func() {
		for _, p := range paths {
			if p != "" {
				_ = removeScratchLogged(p, "EC shard cleanup")
			}
		}
	}()

	// Decode: reconstruct missing data shards from parity, join to the
	// exact size, verify against the part's catalog sha.
	logf(slog.LevelInfo, "worker: RAIT object %d part %d: decoding %d+%d stripe", objectID, partNumber, ec.K, ec.M)
	temps, derr := ecDecodeFile(paths, ec.K, ec.M, size, dst)
	defer func() {
		for _, t := range temps {
			_ = removeScratchLogged(t, "EC decode temp")
		}
	}()
	if derr != nil {
		return derr
	}
	if wantSHA != "" {
		sha, err := sha256File(dst)
		if err != nil {
			return err
		}
		if sha != wantSHA {
			return fmt.Errorf("ec decoded bytes differ: got %s, expected %s", sha, wantSHA)
		}
	}
	return nil
}
