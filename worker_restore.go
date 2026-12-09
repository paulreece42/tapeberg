// The restore half of the worker pass: materialize pending retrieves
// from tape into the restore cache — single objects, multipart parts
// in physical tape order, and erasure-coded stripes with parity
// reconstruction.

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func restoreOne(db *sql.DB, cfg Config, ch Changer, req *RetrieveReq) error {
	if mp, err := isMultipart(db, req.ObjectID); err != nil {
		return err
	} else if mp {
		return restoreMultipart(db, cfg, ch, req)
	}
	// Erasure-coded single object: the "tape file" is a k+m shard
	// stripe, any k of which rebuild the bytes.
	if ec, err := objectEC(db, req.ObjectID); err != nil {
		return err
	} else if ec != nil {
		return restoreOneEC(db, cfg, ch, req, ec)
	}
	tf, err := objectTapeFile(db, req.ObjectID)
	if err != nil {
		// Typed not-found: genuinely no placement (upload incomplete?).
		// Anything else is transient — leave the request pending for the
		// next pass, like drainRestores does for placements (issue #35).
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		if ferr := failRetrieve(db, req.ID, "no tape placement (upload incomplete?)", cfg.Billing); ferr != nil {
			return ferr
		}
		return nil
	}
	logf(slog.LevelInfo, "worker: restoring %s from tape %s (physical %d)", req.Key, tf.Barcode, tf.PhysicalFile)
	if err := ch.Load(tf.Barcode); err != nil {
		if ferr := failRetrieve(db, req.ID, err.Error(), cfg.Billing); ferr != nil {
			return ferr
		}
		return nil
	}
	if err := setRetrieveState(db, req.ID, "restoring"); err != nil {
		return err
	}
	dst, sha, rerr := restoreTapeToCache(context.Background(), cfg, "restore-", fmt.Sprintf("restore-%d", req.ObjectID), cfg.Drive, tf.PhysicalFile)
	if rerr != nil {
		_ = deleteCacheLogged(context.Background(), cfg.restoreCache(), dst, "failed restore")
		fer := failRetrieve(db, req.ID, rerr.Error(), cfg.Billing)
		unloadLogged(ch, "failed restore")
		if fer != nil {
			return fer
		}
		return nil
	}
	if req.SHA256 != "" && sha != req.SHA256 {
		_ = deleteCacheLogged(context.Background(), cfg.restoreCache(), dst, "checksum mismatch")
		fer := failRetrieve(db, req.ID, fmt.Sprintf("checksum mismatch: tape %s gave %s, expected %s", tf.Barcode, sha, req.SHA256), cfg.Billing)
		unloadLogged(ch, "restore checksum mismatch")
		if fer != nil {
			return fer
		}
		return nil
	}
	var old string
	if err := db.QueryRow(`SELECT COALESCE(disk_path,'') FROM objects WHERE id=$1`, req.ObjectID).Scan(&old); err != nil && !errors.Is(err, sql.ErrNoRows) {
		logf(slog.LevelWarn, "worker: restore %s: previous cache locator lookup FAILED: %v", req.Key, err)
	}
	if err := objectToStandard(db, req.ObjectID, dst); err != nil {
		return err
	}
	if old != "" && old != dst {
		_ = deleteCacheLogged(context.Background(), cfg.cacheForLocator(old), old, "replaced restored object")
	}
	if err := restoreComplete(db, req.ID, time.Now().AddDate(0, 0, req.PinDays), req.ObjectSize, cfg.Billing); err != nil {
		return err
	}
	if err := ch.Unload(); err != nil {
		return err
	}
	logf(slog.LevelInfo, "worker: restored %s from %s (pinned %d days)", req.Key, tf.Barcode, req.PinDays)
	return nil
}

// restoreOneEC rebuilds a single erasure-coded object from its shard
// stripe (with parity reconstruction when shards are missing).
func restoreOneEC(db *sql.DB, cfg Config, ch Changer, req *RetrieveReq, ec *ECConfig) error {
	if err := os.MkdirAll(cfg.restoreCache().Workspace(), 0o755); err != nil {
		return err
	}
	var size int64
	if err := db.QueryRow(`SELECT size_bytes FROM objects WHERE id = $1`, req.ObjectID).Scan(&size); err != nil {
		return err
	}
	if err := setRetrieveState(db, req.ID, "restoring"); err != nil {
		return err
	}
	dst := restorePath(cfg, req.ObjectID)
	// Single EC object: one stripe across k+m tapes. The archive request
	// carried part_number 1 (no parts table rows — the multipart
	// default), and the placements live under that part.
	logf(slog.LevelInfo, "worker: restoring %s from RAIT %d+%d stripe", req.Key, ec.K, ec.M)
	if err := ecRestorePart(db, cfg, ch, req.ObjectID, 1, ec, size, req.SHA256, dst); err != nil {
		_ = removeScratchLogged(dst, "failed EC restore")
		if ferr := failRetrieve(db, req.ID, "RAIT restore: "+err.Error(), cfg.Billing); ferr != nil {
			return ferr
		}
		return nil
	}
	locator, err := publishLocalCacheFile(context.Background(), cfg, "restore-", dst)
	if err != nil {
		if ferr := failRetrieve(db, req.ID, "RAIT restore: "+err.Error(), cfg.Billing); ferr != nil {
			return ferr
		}
		return nil
	}
	var old string
	if err := db.QueryRow(`SELECT COALESCE(disk_path,'') FROM objects WHERE id=$1`, req.ObjectID).Scan(&old); err != nil && !errors.Is(err, sql.ErrNoRows) {
		logf(slog.LevelWarn, "worker: restore %s: previous cache locator lookup FAILED: %v", req.Key, err)
	}
	if err := objectToStandard(db, req.ObjectID, locator); err != nil {
		return err
	}
	if old != "" && old != locator {
		_ = deleteCacheLogged(context.Background(), cfg.cacheForLocator(old), old, "replaced restored object")
	}
	if err := restoreComplete(db, req.ID, time.Now().AddDate(0, 0, req.PinDays), req.ObjectSize, cfg.Billing); err != nil {
		return err
	}
	logf(slog.LevelInfo, "worker: restored %s from RAIT %d+%d stripe (pinned %d days)", req.Key, ec.K, ec.M, req.PinDays)
	return nil
}

// restoreMultipart materializes every part of a multipart object,
// verifying each part's sha256 against the catalog. Parts may live on
// different tapes — the changer swaps as needed (and skips swaps when
// consecutive parts share a tape). The S3/CLI read layer concatenates
// the part files in order; they are the merge.
func restoreMultipart(db *sql.DB, cfg Config, ch Changer, req *RetrieveReq) error {
	// Erasure-coded multipart: each part is its own shard stripe
	// (tape_files rows are shards, not the part itself).
	if ec, err := objectEC(db, req.ObjectID); err != nil {
		return err
	} else if ec != nil {
		return restoreMultipartEC(db, cfg, ch, req, ec)
	}
	parts, err := multipartTapeFiles(db, req.ObjectID)
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		if ferr := failRetrieve(db, req.ID, "multipart object has no tape placement (upload incomplete?)", cfg.Billing); ferr != nil {
			return ferr
		}
		return nil
	}
	if err := setRetrieveState(db, req.ID, "restoring"); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.restoreCache().Workspace(), 0o755); err != nil {
		return err
	}
	// Physical placement: parts are archived eagerly as uploads finish, so
	// logical part order may be backwards on media. multipartTapeFiles
	// returns each tape's parts in ascending physical order; reading that
	// way does one rewind+seek per tape and then streams forwards. The
	// S3/CLI read layer concatenates the part files by part number.
	logf(slog.LevelInfo, "worker: restoring %s: %d part(s), reading in physical tape order", req.Key, len(parts))
	cur := int64(0)
	lastBar := ""
	restoredBytes := int64(0)
	for i := range parts {
		p := &parts[i]
		// A part may already be in the cache (still buffered or pinned).
		if p.DiskPath != "" {
			info, err := cfg.cacheForLocator(p.DiskPath).Stat(context.Background(), p.DiskPath)
			if err != nil {
				logf(slog.LevelWarn, "worker: restore %s part %d: cache stat failed: %v — reading from tape", req.Key, p.Number, err)
			} else if info.Exists {
				logf(slog.LevelDebug, "worker: restore %s part %d already in cache", req.Key, p.Number)
				continue
			}
		}
		if p.Barcode != lastBar {
			if err := ch.Load(p.Barcode); err != nil {
				if ferr := failRetrieve(db, req.ID, err.Error(), cfg.Billing); ferr != nil {
					return ferr
				}
				return nil
			}
			lastBar = p.Barcode
			cur = 0
		}
		dst := filepath.Join(cfg.restoreCache().Workspace(), fmt.Sprintf("part-%d-%05d", req.ObjectID, p.Number))
		logf(slog.LevelInfo, "worker: restoring %s part %d from tape %s (physical %d)", req.Key, p.Number, p.Barcode, p.PhysicalFile)
		sha, newCur, rerr := readTapeFileAt(cfg.Drive, p.PhysicalFile, cur, dst)
		if rerr != nil {
			_ = removeScratchLogged(dst, "failed part restore")
			fer := failRetrieve(db, req.ID, fmt.Sprintf("part %d: %v", p.Number, rerr), cfg.Billing)
			unloadLogged(ch, "failed part restore")
			if fer != nil {
				return fer
			}
			return nil
		}
		cur = newCur
		if sha != p.SHA256 {
			_ = removeScratchLogged(dst, "part checksum mismatch")
			fer := failRetrieve(db, req.ID, fmt.Sprintf("part %d checksum mismatch: tape %s gave %s, expected %s", p.Number, p.Barcode, sha, p.SHA256), cfg.Billing)
			unloadLogged(ch, "part checksum mismatch")
			if fer != nil {
				return fer
			}
			return nil
		}
		locator, err := publishLocalCacheFile(context.Background(), cfg, fmt.Sprintf("part-%d-%05d-", req.ObjectID, p.Number), dst)
		if err != nil {
			_ = removeScratchLogged(dst, "failed part publish")
			fer := failRetrieve(db, req.ID, fmt.Sprintf("part %d: %v", p.Number, err), cfg.Billing)
			unloadLogged(ch, "failed part publish")
			if fer != nil {
				return fer
			}
			return nil
		}
		restoredBytes += p.Size
		if err := setPartDiskPath(db, req.ObjectID, p.Number, locator); err != nil {
			return err
		}
		if p.DiskPath != "" && p.DiskPath != locator {
			_ = deleteCacheLogged(context.Background(), cfg.cacheForLocator(p.DiskPath), p.DiskPath, "replaced restored part")
		}
	}
	if err := objectToStandardMultipart(db, req.ObjectID); err != nil {
		return err
	}
	if err := restoreComplete(db, req.ID, time.Now().AddDate(0, 0, req.PinDays), restoredBytes, cfg.Billing); err != nil {
		return err
	}
	unloadLogged(ch, "restore complete")
	tapes := make([]string, 0, len(parts))
	for _, p := range parts {
		if len(tapes) == 0 || tapes[len(tapes)-1] != p.Barcode {
			tapes = append(tapes, p.Barcode)
		}
	}
	logf(slog.LevelInfo, "worker: restored %s (%d parts from %s, pinned %d days)", req.Key, len(parts), strings.Join(tapes, "+"), req.PinDays)
	return nil
}

// restoreMultipartEC rebuilds every part of an EC multipart object;
// each part is decoded from its own k+m shard stripe.
func restoreMultipartEC(db *sql.DB, cfg Config, ch Changer, req *RetrieveReq, ec *ECConfig) error {
	parts, err := listParts(db, req.ObjectID)
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		if ferr := failRetrieve(db, req.ID, "multipart object has no parts (upload incomplete?)", cfg.Billing); ferr != nil {
			return ferr
		}
		return nil
	}
	if err := setRetrieveState(db, req.ID, "restoring"); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.restoreCache().Workspace(), 0o755); err != nil {
		return err
	}
	restoredBytes := int64(0)
	for _, p := range parts {
		// A part may already be in the cache (still buffered or pinned).
		if p.DiskPath != "" {
			info, err := cfg.cacheForLocator(p.DiskPath).Stat(context.Background(), p.DiskPath)
			if err != nil {
				logf(slog.LevelWarn, "worker: restore %s part %d: cache stat failed: %v — reading from tape", req.Key, p.Number, err)
			} else if info.Exists {
				logf(slog.LevelDebug, "worker: restore %s part %d already in cache", req.Key, p.Number)
				continue
			}
		}
		dst := filepath.Join(cfg.restoreCache().Workspace(), fmt.Sprintf("part-%d-%05d", req.ObjectID, p.Number))
		logf(slog.LevelInfo, "worker: restoring %s part %d from RAIT %d+%d", req.Key, p.Number, ec.K, ec.M)
		if err := ecRestorePart(db, cfg, ch, req.ObjectID, int64(p.Number), ec, p.Size, p.SHA256, dst); err != nil {
			_ = removeScratchLogged(dst, "failed EC part restore")
			if ferr := failRetrieve(db, req.ID, fmt.Sprintf("part %d: %v", p.Number, err), cfg.Billing); ferr != nil {
				return ferr
			}
			return nil
		}
		locator, err := publishLocalCacheFile(context.Background(), cfg, fmt.Sprintf("part-%d-%05d-", req.ObjectID, p.Number), dst)
		if err != nil {
			_ = removeScratchLogged(dst, "failed EC part publish")
			if ferr := failRetrieve(db, req.ID, fmt.Sprintf("part %d: %v", p.Number, err), cfg.Billing); ferr != nil {
				return ferr
			}
			return nil
		}
		restoredBytes += p.Size
		if err := setPartDiskPath(db, req.ObjectID, p.Number, locator); err != nil {
			return err
		}
		if p.DiskPath != "" && p.DiskPath != locator {
			_ = deleteCacheLogged(context.Background(), cfg.cacheForLocator(p.DiskPath), p.DiskPath, "replaced EC-restored part")
		}
	}
	if err := objectToStandardMultipart(db, req.ObjectID); err != nil {
		return err
	}
	if err := restoreComplete(db, req.ID, time.Now().AddDate(0, 0, req.PinDays), restoredBytes, cfg.Billing); err != nil {
		return err
	}
	logf(slog.LevelInfo, "worker: restored %s (%d RAIT %d+%d parts, pinned %d days)",
		req.Key, len(parts), ec.K, ec.M, req.PinDays)
	return nil
}
