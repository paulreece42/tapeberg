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
	"strings"
	"sync"
	"syscall"
	"time"
)

// errArchiveWaiting ends an archive pass when the pool has no tape that
// fits: the request stays pending for media to be added, instead of the
// old failArchive that stranded it permanently (issue #40).
var errArchiveWaiting = errors.New("archives waiting for media")

// Config is the validated environment configuration (see main.go).
type Config struct {
	DBURL     string
	Drive     string
	BufferDir string
	// UploadBufferDir/RestoreBufferDir override BufferDir for the two
	// cache roles. Empty means "use BufferDir". For CACHE=s3 they only
	// relocate the transient workspace; persistent bytes stay in the
	// configured bucket.
	UploadBufferDir  string
	RestoreBufferDir string
	ChangerMode      string
	ChangerDev       string
	AckDir           string
	Pool             string // tape pool this rig draws from (isolation)
	// Schema is the Postgres schema holding the catalog (TAPEBERG_SCHEMA,
	// default public). Used by backup-catalog's pg_dump -n; keep it in
	// sync with the search_path the rest of the binary uses.
	Schema string
	Auth   string // auth backend: builtin (default), ldap/ad later
	// CacheKind selects the staging/restore backend: file (default) or s3.
	CacheKind string
	// S3-compatible cache backend settings (used when CacheKind=s3).
	CacheS3Endpoint  string
	CacheS3Bucket    string
	CacheS3Prefix    string
	CacheS3Region    string
	CacheS3Key       string
	CacheS3Secret    string
	CacheS3PathStyle bool
	// CacheStore is the constructed backend. Config values built
	// directly may leave it nil; cache() then falls back to file.
	CacheStore Cache
	// UploadCacheStore/RestoreCacheStore are optional directional
	// backends built by LoadConfig. Nil means "use CacheStore".
	UploadCacheStore  Cache
	RestoreCacheStore Cache
	// UploadBackpressure makes uploads wait at the buffer ceiling for
	// the worker instead of failing immediately with ErrBufferFull.
	// Default false preserves the fail-fast 507 behavior.
	UploadBackpressure bool
	// Billing enables hourly per-user/per-bucket usage rollups for
	// external billing. It defaults to true; false skips all usage
	// writes in the S3 endpoint and worker (existing rollups stay
	// readable with `tapeberg usage`).
	Billing bool
	// BillingFlushSeconds is how long the S3 process aggregates request
	// counters in memory before flushing a batch to the catalog. A
	// graceful shutdown flushes immediately; SIGKILL can lose the
	// current interval.
	BillingFlushSeconds int
	// RepackThreshold is the dead-bytes percentage that makes the
	// worker rewrite a tape (CTA-style repack). 0 disables.
	RepackThreshold int
	// TapeFullFloorPct: a tape with less than this percent of FREE
	// capacity counts as "full enough" and pickTape skips it for new
	// writes (unless nothing else fits — the floor is lifted rather
	// than stalling). Tops off near-full tapes cost a manual-changer
	// human a swap for the last dribble, and written_bytes drifts a
	// few percent from real media (issue #58). 0 disables the floor.
	TapeFullFloorPct int
	// BufferMaxPct: refuse uploads once the staging filesystem is this
	// many percent full (issue #66) — 507 InsufficientStorage on the
	// headers, so clients back off instead of filling the disk while
	// the worker waits on a tape. 0 disables the ceiling.
	BufferMaxPct int
	// StaleJobMinutes: in-flight jobs (archive 'assigned', retrieve
	// 'restoring') whose assigned_at is older than this are reaped back
	// to 'pending' at worker startup — a dead worker's rows would only
	// ever be recovered by manual SQL (issue #33). The startup holds the
	// exclusive buffer lock, so reaped rows can only be ours or (on a
	// future shared catalog) a long-dead remote node's. Defaults to 30;
	// 0 reaps any in-flight row (single-worker purists).
	StaleJobMinutes int
	// UploadTTLDays is how long an open multipart upload may sit
	// un-completed and un-aborted before the worker janitor
	// tombstones it (S3 lifecycle "AbortIncompleteMultipartUpload").
	// Default 7. 0 disables the sweep.
	UploadTTLDays int
	// TapeFlushFiles/TapeFlushBytes are the CTA-style batching limits for
	// normal tape archives: write immediate filemarks, then issue one
	// synchronous MTWEOF 0 barrier after this many files or bytes (whichever
	// comes first), and only then finalize catalog/cache state. Defaults
	// match CTA (200 files / 32 GB). A value of 1 restores per-file sync
	// flushing; the worker always flushes at end of queue and tape changes.
	TapeFlushFiles int
	TapeFlushBytes int64
	// Part size policy (multipart). Min applies to every part except
	// the final one, enforced S3-style at CompleteMultipartUpload; max
	// is enforced per UploadPart. On tape rigs raise the minimum —
	// small parts shoe-shine the drive and litter the catalog.
	PartMinBytes int64
	PartMaxBytes int64
	// Drives are all tape drives available to this rig, in DTE order
	// (TAPEBERG_DRIVES). RAIT shard stripes write/read in parallel
	// across them; the first entry is the single-drive path's drive.
	Drives   []string
	S3Listen string
	S3Key    string
	S3Secret string
}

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

// restorePath is where a restored copy lands: named by object id, never
// by key (keys are client input — see checkObjectKey).
func restorePath(cfg Config, objectID int64) string {
	return filepath.Join(cfg.restoreCache().Workspace(), fmt.Sprintf("restore-%d", objectID))
}
