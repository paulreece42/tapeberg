// The worker drains the catalog queues against real tape.
//
// Designed to run as a one-shot from cron (see deploy/tapeberg-worker.cron):
// a single flock-guarded `tapeberg worker` pass processes archive requests,
// then retrieve requests, then the pin-expiry sweep, then exits.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
)

// errArchiveWaiting ends an archive pass when the pool has no tape that
// fits: the request stays pending for media to be added, instead of the
// old failArchive that stranded it permanently (issue #40).
var errArchiveWaiting = errors.New("archives waiting for media")

func newChanger(cfg Config) (Changer, error) {
	switch cfg.ChangerMode {
	case "manual":
		return &ManualChanger{AckDir: cfg.AckDir, Drive: cfg.Drive, Notify: NewNotifierFromEnv()}, nil
	case "robot":
		return NewRobotChanger(cfg.ChangerDev)
	}
	return nil, fmt.Errorf("unknown changer mode %q", cfg.ChangerMode)
}

func RunWorker(cfg Config) error {
	// Single instance per buffer/rig: concurrent workers interleave mt
	// ops on one drive and race archive claims. Lock inside the binary
	// so cron AND manual runs serialize (the cron line no longer needs
	// its own flock — it would deadlock against this one).
	workspace := cfg.cache().Workspace()
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		logf(slog.LevelError, "worker: cannot create workspace %s: %v", workspace, err)
		return err
	}
	lf, err := os.OpenFile(filepath.Join(workspace, ".worker.lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		logf(slog.LevelError, "worker: cannot open lock file in %s: %v", workspace, err)
		return err
	}
	defer func() {
		if err := lf.Close(); err != nil {
			logf(slog.LevelDebug, "worker: lock file close failed: %v", err)
		}
	}()
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			logf(slog.LevelInfo, "worker: another instance holds the lock; skipping this pass")
			return nil
		}
		logf(slog.LevelError, "worker: cannot lock %s: %v", workspace, err)
		return err
	}
	logf(slog.LevelDebug, "worker: pass start (pool %s, cache %s)", cfg.Pool, cfg.cache().Describe())
	db, err := openDB(cfg.DBURL)
	if err != nil {
		logf(slog.LevelError, "worker: open catalog FAILED: %v", err)
		return err
	}
	defer db.Close()
	// Crash recovery (issue #33): the exclusive buffer lock is held and
	// this rig has exactly one worker, so any row still in-flight is a
	// job whose worker died — reset it and let this pass redo it. The
	// staleness threshold keeps a future shared-catalog worker from
	// stepping on another node's fresh jobs; updated_at backfills rows
	// stranded before 0012 added assigned_at.
	reap := func(table string) int64 {
		q := fmt.Sprintf(
			`UPDATE %s SET state='pending', assigned_at=NULL, updated_at=now()
			  WHERE state=%s AND COALESCE(assigned_at, updated_at) < now() - interval '%d minutes'`,
			table, "'"+map[string]string{"archive_requests": "assigned", "retrieve_requests": "restoring"}[table]+"'", cfg.StaleJobMinutes)
		res, err := db.Exec(q)
		if err != nil {
			// Loud, not silent: a failed re-apply usually means the
			// catalog predates migration 0012 — with the error
			// swallowed, a stale-migration box just skips recovery
			// forever (seen on the production rig while migrations
			// lagged the deployed binary).
			logf(slog.LevelError, "worker: stale-job reap FAILED (%s): %v — is migration 0012 applied?", table, err)
			return -1
		}
		n, err := res.RowsAffected()
		if err != nil {
			logf(slog.LevelWarn, "worker: stale-job reap (%s) row count unavailable: %v", table, err)
			return 0
		}
		return n
	}
	arn, rrn := reap("archive_requests"), reap("retrieve_requests")
	if arn > 0 || rrn > 0 {
		logf(slog.LevelInfo, "worker: recovered %d stale archive + %d stale restore job(s) from a dead worker", arn, rrn)
		notifyLogged(NewNotifierFromEnv(), fmt.Sprintf("📼 tapeberg: reaped %d stale in-flight job(s) — previous worker died? (archive %d, restore %d)", arn+rrn, arn, rrn))
	}
	ch, err := newChanger(cfg)
	if err != nil {
		logf(slog.LevelError, "worker: changer setup FAILED: %v", err)
		return err
	}
	if err := drainArchives(db, cfg, ch); err != nil {
		logf(slog.LevelError, "worker: archive pass FAILED: %v", err)
		return err
	}
	if err := drainRestores(db, cfg, ch); err != nil {
		logf(slog.LevelError, "worker: restore pass FAILED: %v", err)
		return err
	}
	if err := repackPass(db, cfg, ch); err != nil {
		logf(slog.LevelError, "worker: repack pass FAILED: %v", err)
		return err
	}
	if err := uploadSweep(db, cfg); err != nil {
		logf(slog.LevelError, "worker: upload sweep FAILED: %v", err)
		return err
	}
	if err := expirySweep(db, cfg, cfg.Pool); err != nil {
		logf(slog.LevelError, "worker: expiry sweep FAILED: %v", err)
		return err
	}
	logf(slog.LevelDebug, "worker: pass complete (pool %s)", cfg.Pool)
	return nil
}

// uploadSweep tombstones multipart uploads that were started but
// never completed or aborted — crashed clients, forgotten pipelines.
// Same semantics as AbortMultipartUpload: queued part archives are
// cancelled, buffered disk parts removed, parts already on tape become
// dead bytes for repack.
func uploadSweep(db *sql.DB, cfg Config) error {
	if cfg.UploadTTLDays <= 0 {
		return nil
	}
	ids, err := abandonedUploads(db, cfg.UploadTTLDays, cfg.Pool)
	if err != nil || len(ids) == 0 {
		return err
	}
	for _, id := range ids {
		key, kerr := objectKeyByID(db, id)
		if kerr != nil {
			logf(slog.LevelWarn, "worker: abandoned upload %d: key lookup failed: %v", id, kerr)
		}
		paths, err := softDeleteObject(db, id)
		if err != nil {
			return err
		}
		for _, p := range paths {
			_ = deleteCacheLogged(context.Background(), cfg.cacheForLocator(p), p, "abandoned multipart upload")
		}
		logf(slog.LevelWarn, "worker: abandoned multipart upload %q expired after %d day(s) — tombstoned", key, cfg.UploadTTLDays)
	}
	return nil
}

// drainArchives writes each pending object to tape, oldest first, filling
// tapes in sequence. On EOM the tape is marked full and the request is
// re-queued; partial data (no filemark) is overwritten by the next write.
func drainArchives(db *sql.DB, cfg Config, ch Changer) error {
	sess := &tapeWriteSession{}
	defer sess.release(ch)
	batch := newArchiveBatch(db, cfg, sess)
	defer batch.abort()
	announced := false
	for {
		reqs, err := pendingArchives(db, cfg.Pool)
		if err != nil {
			return err
		}
		if len(reqs) == 0 {
			if !announced {
				logf(slog.LevelDebug, "worker: archive queue empty")
			}
			return batch.flush()
		}
		if !announced {
			logf(slog.LevelInfo, "worker: archive queue: %d request(s) pending in pool %s", len(reqs), cfg.Pool)
			announced = true
		}
		if err := archiveOne(db, cfg, ch, &reqs[0], sess, batch); err != nil {
			if errors.Is(err, errArchiveWaiting) {
				// The pool is out of tape space: leave everything pending
				// and end the pass — the retrieves and repack still run.
				// Failing here would permanently strand the batch and its
				// callers would report success (issue #40).
				if ferr := batch.flush(); ferr != nil {
					return ferr
				}
				logf(slog.LevelWarn, "worker: pool %s: no tape fits — %d archive request(s) wait for media", cfg.Pool, len(reqs))
				notifyLogged(NewNotifierFromEnv(), fmt.Sprintf("📼 tapeberg: pool %s has no tape that fits — %d archive request(s) waiting for media", cfg.Pool, len(reqs)))
				return nil
			}
			return err
		}
		if batch.due(cfg) {
			if err := batch.flush(); err != nil {
				return err
			}
		}
	}
}

// drainRestores restores each pending request, oldest first, verifying
// the tape's bytes against the catalog's sha256 (pin-as-restore).
func drainRestores(db *sql.DB, cfg Config, ch Changer) error {
	announced := false
	for {
		reqs, err := pendingRetrieves(db, cfg.Pool)
		if err != nil {
			return err
		}
		if len(reqs) == 0 {
			if !announced {
				logf(slog.LevelDebug, "worker: restore queue empty")
			}
			return nil
		}
		if !announced {
			logf(slog.LevelInfo, "worker: restore queue: %d request(s) pending in pool %s", len(reqs), cfg.Pool)
			announced = true
		}
		req := &reqs[0]
		// Never load a tape this library doesn't hold. Requests queued
		// before restores resolved their pool from placement can sit in
		// the wrong pool; hand them to the pool that owns the tapes.
		pp, err := placementPool(db, req.ObjectID)
		if err != nil {
			if !errors.Is(err, errSpansPools) {
				return err // transient: leave the request pending for the next run
			}
			if ferr := failRetrieve(db, req.ID, err.Error(), cfg.Billing); ferr != nil {
				return ferr // never spin on a request we couldn't fail
			}
			continue
		}
		if pp != "" && pp != cfg.Pool {
			if err := setRetrievePool(db, req.ID, pp); err != nil {
				return err
			}
			logf(slog.LevelInfo, "worker: restore of %s re-routed %s -> %s (its tapes are in pool %s)", req.Key, cfg.Pool, pp, pp)
			continue
		}
		if err := restoreOne(db, cfg, ch, req); err != nil {
			return err
		}
	}
}

func cachePutFile(ctx context.Context, c Cache, hint, path string) (CacheObject, error) {
	f, err := os.Open(path)
	if err != nil {
		return CacheObject{}, err
	}
	defer closeLogged(f, "cache upload source")
	return c.Put(ctx, hint, f)
}

// publishLocalCacheFile moves a file produced by an EC/restore operation
// into the configured restore cache. The file backend returns it in
// place (it is already in the restore cache directory); S3 uploads it
// and removes the scratch copy.
func publishLocalCacheFile(ctx context.Context, cfg Config, hint, path string) (string, error) {
	c := cfg.restoreCache()
	if c.Kind() == "file" {
		return path, nil
	}
	st, err := cachePutFile(ctx, c, hint, path)
	if err != nil {
		return "", err
	}
	_ = removeScratchLogged(path, "S3 cache upload")
	return st.Locator, nil
}

// restoreTapeToCache writes one physical tape file into the restore
// cache and returns its locator plus the sha256 read from tape. S3 uses
// a transient scratch file because tape reads need a local destination;
// the file backend writes straight into the restore cache directory.
func restoreTapeToCache(ctx context.Context, cfg Config, hint, name, dev string, physical int64) (locator, sha string, err error) {
	c := cfg.restoreCache()
	if c.Kind() == "file" {
		if err := os.MkdirAll(c.Workspace(), 0o755); err != nil {
			return "", "", err
		}
		dst := filepath.Join(c.Workspace(), name)
		sha, err := readTapeFile(dev, physical, dst)
		if err != nil {
			_ = removeScratchLogged(dst, "failed restore")
			return "", "", err
		}
		return dst, sha, nil
	}
	if err := os.MkdirAll(c.Workspace(), 0o755); err != nil {
		return "", "", err
	}
	tmp, err := os.CreateTemp(c.Workspace(), name+"-*")
	if err != nil {
		return "", "", err
	}
	tmpPath := tmp.Name()
	closeLogged(tmp, "restore scratch file")
	sha, err = readTapeFile(dev, physical, tmpPath)
	if err != nil {
		_ = removeScratchLogged(tmpPath, "failed restore")
		return "", "", err
	}
	st, perr := cachePutFile(ctx, c, hint, tmpPath)
	_ = removeScratchLogged(tmpPath, "S3 cache restore upload")
	if perr != nil {
		return "", "", perr
	}
	return st.Locator, st.SHA256, nil
}

// expirySweep unpins restores whose Glacier-style pin has lapsed.
func expirySweep(db *sql.DB, cfg Config, pool string) error {
	rows, err := expiredRestores(db, pool)
	if err != nil {
		return err
	}
	for _, e := range rows {
		if e.DiskPath != "" {
			if err := cfg.cacheForLocator(e.DiskPath).Delete(context.Background(), e.DiskPath); err != nil {
				return err
			}
		}
		// Multipart: the pin lives in the part files.
		paths, err := clearPartDiskPaths(db, e.ObjectID)
		if err != nil {
			return err
		}
		for _, p := range paths {
			if err := cfg.cacheForLocator(p).Delete(context.Background(), p); err != nil {
				return err
			}
		}
		if err := objectToGlacier(db, e.ObjectID); err != nil {
			return err
		}
		if err := markRetrieveExpired(db, e.ReqID); err != nil {
			return err
		}
		if len(paths) > 0 {
			logf(slog.LevelWarn, "worker: pin expired — %s (%d parts) unpinned back to GLACIER", filepath.Base(paths[0]), len(paths))
		} else {
			logf(slog.LevelWarn, "worker: pin expired — %s unpinned back to GLACIER", e.DiskPath)
		}
	}
	return nil
}

// restorePath is where a restored copy lands: named by object id, never
// by key (keys are client input — see checkObjectKey).
func restorePath(cfg Config, objectID int64) string {
	return filepath.Join(cfg.restoreCache().Workspace(), fmt.Sprintf("restore-%d", objectID))
}
