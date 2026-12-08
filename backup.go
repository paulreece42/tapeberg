package main

// backup-catalog catalogs its own survival kit: a plain-SQL pg_dump of
// the catalog schema, compressed with gzip, archived to tape through
// the ordinary (non-EC) worker path — then it prints tool-less
// disaster-recovery instructions to stdout, written so the printout is
// the only artifact needed to get a lost catalog back (cron + mail
// friendly: everything actionable is plain text).
//
// Why these choices: EC pools are refused (the request explicitly wants
// recovery achievable without assembling shards); the dump is plain SQL
// rather than pg_dump's custom format so recovery needs only zcat and
// psql, never matching pg_restore versions; and the on-tape object is a
// raw byte stream behind one filemark (see writeTapeFile), which a bare
// `mt fsf` + `dd` can retrieve.

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"text/template"
	"time"
)

const catalogBackupBucket = "_catalog"

// catalogDumpTimeoutDefault caps how long the command waits for the
// worker to move the dump to tape before failing loudly (env
// TAPEBERG_BACKUP_TIMEOUT_MIN, 0 disables the cap).
const catalogDumpTimeoutDefault = 30

type catalogBackupDoc struct {
	DateUTC    string
	Key        string
	Bucket     string
	Size       int64
	SHA256     string
	Schema     string
	Pool       string
	Tape       string // barcode
	Filenumber int64  // 1-based tape file number of the dump stream
	FsfCount   int64  // files to skip past: Filenumber-1 (0 = first file)
	Device     string // cfg.Drive when configured; empty → placeholders
	Objects    int64  // live object rows covered by the dump (assertable)
	Placements int64  // tape_files rows covered by the dump (assertable)
	// Both dumps ship inside the tar; the plain one is the tool-less
	// floor, the custom-format one feeds pg_restore.
	PlainName  string // <key-stem>.sql.gz inside the tar
	PlainSHA   string
	CustomName string // <key-stem>.dump (pg_dump -Fc)
	CustomSHA  string
}

// TapeBlockBytes is the writer's per-write size in variable-block mode.
func (catalogBackupDoc) TapeBlockBytes() int { return tapeChunk }

// TarBlockFactor is the `tar -b` record that matches the writer's tape
// blocks: tar reads factor*512 bytes per request, and st rejects reads
// smaller than a tape block with ENOMEM.
func (catalogBackupDoc) TarBlockFactor() int { return tapeChunk / 512 }

func cmdBackupCatalog(cfg Config, timeoutMin int) error {
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()

	// The backup bucket is system-owned (owner 0) in this rig's pool.
	if err := createBucketIfAbsent(db, catalogBackupBucket, cfg.Pool, 0, "system"); err != nil {
		return fmt.Errorf("ensuring bucket %s: %w", catalogBackupBucket, err)
	}
	pool, err := bucketPool(db, catalogBackupBucket)
	if err != nil {
		return err
	}
	if pool != cfg.Pool {
		return fmt.Errorf("bucket %s archives to pool %q but this process serves pool %q (TAPEBERG_POOL) — rebind it with 'tapeberg bucket set-pool %s %s'",
			catalogBackupBucket, pool, cfg.Pool, catalogBackupBucket, cfg.Pool)
	}
	// Tool-less recovery is only possible for a single-copy layout: an
	// EC pool would need shard reassembly the instructions cannot ask a
	// bare-bones client to do. Refuse loudly instead of writing a
	// recovery document that quietly lies.
	if ec, err := poolEC(db, pool); err != nil {
		return err
	} else if ec != nil {
		return fmt.Errorf("pool %q uses erasure coding — backup-catalog refuses it: the printed recovery steps dd single files and cannot reassemble shards. Bind %s to a plain pool with 'tapeberg bucket set-pool %s <plain-pool>'",
			pool, catalogBackupBucket, catalogBackupBucket)
	}

	// 1. Dump both formats into a temp dir under the cache workspace
	// (same filesystem rules as any staged upload; removed on exit).
	//   - plain SQL: the tool-less floor (gunzip + psql, no pg_restore)
	//   - custom (-Fc): feeds pg_restore for selective/parallel restores
	// They ship together in one tar: `mt fsf` + `tar -b <factor> -xvf
	// /dev/nst0` is the whole device-level recovery thanks to tar's own
	// zero-block terminator. The -b factor must match tapeChunk: our
	// writer emits 256 KiB tape blocks and st rejects tar's default 10 KiB
	// reads with ENOMEM; the doc keeps a dd fallback for byte-exact sha
	// proof.
	tmpDir, err := os.MkdirTemp(cfg.cache().Workspace(), "catalog-dump-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)
	stem := time.Now().UTC().Format("catalog-backup-20060102T150405Z")
	plainPath := tmpDir + "/" + stem + ".sql.gz"
	customPath := tmpDir + "/" + stem + ".dump"
	if err := runPgDump(cfg, plainPath, customPath); err != nil {
		return err
	}
	plainSHA, plainSize, err := fileSHA256(plainPath)
	if err != nil {
		return err
	}
	customSHA, customSize, err := fileSHA256(customPath)
	if err != nil {
		return err
	}
	tarPath := tmpDir + "/backup.tar"
	if err := exec.Command("tar", "-cf", tarPath, "-C", tmpDir,
		stem+".sql.gz", stem+".dump").Run(); err != nil {
		return fmt.Errorf("tar failed: %w", err)
	}
	key := stem + ".tar"
	objSHA, _, err := fileSHA256(tarPath)
	if err != nil {
		return err
	}
	logf(slog.LevelInfo, "dumped catalog: plain %d B (sha256 %s), custom %d B (sha256 %s)",
		plainSize, plainSHA, customSize, customSHA)
	// Row counts the dump contains ("at dump time"): the instructions
	// become assertable — on restore these counts must reappear.
	var objects, placements int64
	if err := db.QueryRow(`SELECT
		(SELECT count(*) FROM objects WHERE deleted_at IS NULL),
		(SELECT count(*) FROM tape_files)`).Scan(&objects, &placements); err != nil {
		return err
	}

	// 2. Archive it the usual way (staging → buffer → tape via the
	// worker). Same path as `tapeberg ingest`, identical catalog rows.
	in, err := os.Open(tarPath)
	if err != nil {
		return err
	}
	obj, err := ingestStream(db, cfg, catalogBackupBucket, key, in, pool, 0)
	in.Close()
	if err != nil {
		return err
	}
	logf(slog.LevelInfo, "queued %s into bucket %s (%d bytes) — waiting for the worker to write it to tape...",
		key, catalogBackupBucket, obj.Size)

	// 3. Wait for the object to reach tape (GLACIER), then read its
	// placement — the instructions are meaningless until the bytes are
	// really there, and stale "here's a tape number" text is worse than
	// a loud failure.
	tape, fileNo, err := waitForCatalogBackupPlacement(db, obj.ID, timeoutMin)
	if err != nil {
		return err
	}
	doc := catalogBackupDoc{
		DateUTC:    time.Now().UTC().Format("2006-01-02 15:04 UTC"),
		Key:        key,
		Bucket:     catalogBackupBucket,
		Size:       obj.Size,
		SHA256:     objSHA,
		Schema:     cfg.Schema,
		Pool:       pool,
		Tape:       tape,
		Filenumber: fileNo,
		FsfCount:   fileNo - 1,
		Device:     cfg.Drive,
		Objects:    objects,
		Placements: placements,
		PlainName:  stem + ".sql.gz",
		PlainSHA:   plainSHA,
		CustomName: stem + ".dump",
		CustomSHA:  customSHA,
	}
	return renderCatalogRecoveryDoc(os.Stdout, doc)
}

// runPgDump writes a plain-text dump (gzipped) AND a custom-format dump
// (-Fc, internally compressed) of cfg.Schema. The plain SQL is the
// recovery floor (gunzip + psql only); -Fc additionally ships so a
// restored toolchain can do selective/parallel pg_restore.
func runPgDump(cfg Config, plainPath, customPath string) error {
	dumpStderr := &errBuffer{}
	dump := exec.Command("pg_dump", "--no-owner", "--no-privileges",
		"--format=plain", "-n", cfg.Schema, cfg.DBURL)
	dump.Stderr = dumpStderr
	pgDumpOut, err := dump.StdoutPipe()
	if err != nil {
		return err
	}
	gz := exec.Command("gzip", "-1")
	gz.Stdin = pgDumpOut
	gzTmp, err := os.Create(plainPath)
	if err != nil {
		return err
	}
	gz.Stdout = gzTmp
	gzErr := &errBuffer{}
	gz.Stderr = gzErr
	if err := gz.Start(); err != nil {
		gzTmp.Close()
		return fmt.Errorf("starting gzip: %w", err)
	}
	if err := dump.Start(); err != nil {
		pgDumpOut.Close() // release gzip's stdin so it can exit
		if werr := gz.Wait(); werr != nil {
			logf(slog.LevelWarn, "backup: gzip cleanup FAILED: %v", werr)
		}
		gzTmp.Close()
		return fmt.Errorf("starting pg_dump: %w", err)
	}
	derr := dump.Wait()
	pgDumpOut.Close()
	gerr := gz.Wait()
	gzTmp.Close()
	if derr != nil {
		return fmt.Errorf("pg_dump failed: %v: %s", derr, dumpStderr.String())
	}
	if gerr != nil {
		return fmt.Errorf("gzip failed: %v: %s", gerr, gzErr.String())
	}

	customStderr := &errBuffer{}
	custom := exec.Command("pg_dump", "--no-owner", "--no-privileges",
		"--format=custom", "-n", cfg.Schema, "-f", customPath, cfg.DBURL)
	custom.Stderr = customStderr
	if err := custom.Run(); err != nil {
		return fmt.Errorf("custom pg_dump failed: %v: %s", err, customStderr.String())
	}
	return nil
}

type errBuffer struct{ b []byte }

func (e *errBuffer) Write(p []byte) (int, error) {
	e.b = append(e.b, p...)
	return len(p), nil
}

func (e *errBuffer) String() string { return string(e.b) }

// fileSHA256 streams the file's digest. The dump members' sha256s go
// into the printed instructions — a recovery that can't verify what it
// read isn't recovery.
func fileSHA256(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return "", 0, err
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), fi.Size(), nil
}

// waitForCatalogBackupPlacement polls until the object is fully on tape
// (storage class GLACIER), then returns its tape barcode and 1-based
// tape file number. Fails loudly: a silently-waiting backup command
// would leave the cron output empty, but a stale or missing placement
// is worse than an error, so both are surfaced. timeoutMinutes 0 = no
// deadline (the worker owns the tape; it may legitimately be busy).
const catalogBackupPlacementQuery = `
			SELECT t.barcode, tf.physical_file
			FROM tape_files tf JOIN tapes t ON t.id = tf.tape_id
			WHERE tf.object_id = $1 AND tf.part_number = 1`

func waitForCatalogBackupPlacement(db *sql.DB, objectID int64, timeoutMinutes int) (string, int64, error) {
	var deadline time.Time
	if timeoutMinutes > 0 {
		deadline = time.Now().Add(time.Duration(timeoutMinutes) * time.Minute)
	}
	for {
		class := ""
		live := false
		err := db.QueryRow(`SELECT storage_class, (disk_path IS NULL AND storage_class = 'GLACIER')
			FROM objects WHERE id = $1 AND deleted_at IS NULL`, objectID).Scan(&class, &live)
		if err != nil {
			return "", 0, err
		}
		if live && class == "GLACIER" {
			var tape string
			var physicalFile int64
			err := db.QueryRow(catalogBackupPlacementQuery, objectID).Scan(&tape, &physicalFile)
			if errors.Is(err, sql.ErrNoRows) {
				return "", 0, fmt.Errorf("object %d is GLACIER but has no tape_files placement — catalog inconsistency; refusing to print instructions", objectID)
			}
			if err != nil {
				return "", 0, err
			}
			return tape, physicalFile, nil
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return "", 0, fmt.Errorf("dump is not on tape after %d minute(s) — its archive request is still pending (worker running? tape space?). Free media or run one worker pass, then re-run backup-catalog once the queue drains", timeoutMinutes)
		}
		time.Sleep(2 * time.Second)
	}
}

const catalogRecoveryTemplate = `# TAPEBERG CATALOG DISASTER RECOVERY INSTRUCTIONS

Generated {{.DateUTC}} by tapeberg backup-catalog.

## What is stored, and where

A tar archive with BOTH dump formats of the tapeberg catalog (Postgres
schema {{.Schema}}):

  - {{.PlainName}} — plain SQL, gzipped. Restores with nothing but
    zcat and psql, no pg_restore, no version matching.
  - {{.CustomName}} — pg_dump custom format (-Fc) for selective or
    parallel restores via pg_restore.

It was written to tape **{{.Tape}}** as an ordinary object, key {{.Key}}
in bucket {{.Bucket}} ({{.Size}} bytes on tape: one raw byte stream
behind a single tape filemark).

- Verify the extracted plain dump:  sha256 == {{.PlainSHA}}
- Verify the extracted custom dump: sha256 == {{.CustomSHA}}
- Whole tar (if you dd it instead of untarring): sha256 == {{.SHA256}}
- Tape: **{{.Tape}}**, physical tape file number {{.Filenumber}}
  (tape files count from the beginning of the tape, starting at 1).
- Contents at dump time: {{.Objects}} live object rows, {{.Placements}}
  tape placement rows. After a restore these counts must match.

## Recovering (any Linux box with mt, tar and PostgreSQL)

1. Load tape **{{.Tape}}** into the drive and CONFIRM the cartridge label
   matches the barcode — mixed-up carts are the classic recovery failure.
2. Find the drive's NON-rewinding device node: lsscsi -g — the tape entry's
   non-rewinding path (ends in nst, e.g. /dev/nst0). Every command below
   uses that node; the rewinding /dev/stN name would undo the positioning.
3. Rewind the tape:
       mt -f {{.Device}} rewind
4. Skip forward to the backup. It is tape file {{.Filenumber}}, and
   files are 1-based, so skip {{.FsfCount}} file(s) with mt fsf; after
   {{.FsfCount}} skip(s) the head sits exactly on it:{{if .FsfCount}}
       mt -f {{.Device}} fsf {{.FsfCount}}{{else}}
       (it is the first file on the tape; nothing to skip){{end}}
5. Extract the tar straight off the device. The writer uses
   {{.TapeBlockBytes}}-byte tape blocks, so tar must read with the
   matching record size — tar's default 10 KiB reads fail on this
   tape with "Cannot allocate memory", and -b {{.TarBlockFactor}} is
   that match. tar stops at its own end-of-archive:
       tar -b {{.TarBlockFactor}} -xvf {{.Device}}
   (this writes {{.PlainName}} and {{.CustomName}} into the current
   directory; use -C /some/dir to land them elsewhere)
6. Verify BEFORE trusting it:
       sha256sum {{.PlainName}} {{.CustomName}}
   They MUST print {{.PlainSHA}} and {{.CustomSHA}}. If they do not,
   stop: check the cartridge barcode, then the adjacent file numbers —
   off-by-one positioning is the classic error. (dd fallback for a
   byte-exact copy instead of tar: dd if={{.Device}} bs=262144 of=backup.tar
   then sha256sum backup.tar == {{.SHA256}}, then tar -xf backup.tar.)
7. Load the plain dump into a fresh database:
       createdb tapeberg
       zcat {{.PlainName}} | psql -d tapeberg
   (pg_restore users: pg_restore -d tapeberg -j4 {{.CustomName}})
8. Point TAPEBERG_DB_URL at the restored database and sanity check:
       tapeberg status
       tapeberg doctor
   The rebuilt catalog carries every tape placement (tape_files), so
   tapeberg restore and the S3 interface work as before. The only data
   NOT covered: objects still staged in the cache — archived
   objects (GLACIER) are all in the dump.

## Notes

- The dump describes placements; it does NOT contain tape data. The
  tapes themselves are the other half of the backup. Store the latest
  backup tape(s) away from this machine.
- Keep at least the two most recent backups before recycling any tape.
- The plain dump keeps recovery working with only mt, tar, zcat and
  psql — no tapeberg binaries, no matching pg_restore versions — while
  the custom dump speeds up selective restores once postgres tools are
  back.
- Cron form: tapeberg backup-catalog | mail -s 'tapeberg catalog backup' you@example.com
`

// renderCatalogRecoveryDoc prints the tool-less recovery instructions.
// Every number comes from the catalog row written moments ago; the
// template's arithmetic (fsf = filenumber - 1) is pinned in up tests so
// the printout can never quietly lie about positioning.
func renderCatalogRecoveryDoc(w io.Writer, d catalogBackupDoc) error {
	doc := d
	if doc.Device == "" {
		doc.Device = "/dev/nst0"
	}
	tmpl, err := template.New("recovery").Parse(catalogRecoveryTemplate)
	if err != nil {
		return err
	}
	return tmpl.Execute(w, doc)
}
