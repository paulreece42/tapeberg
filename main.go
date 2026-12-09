// Tapeberg: a personal Glacier on your own tape.
//
// Configuration comes from the environment:
//
//	TAPEBERG_DB_URL       required  postgres://... (see docs/database.md)
//	TAPEBERG_DRIVE        required  non-rewinding tape device, e.g. /dev/nst1
//	TAPEBERG_BUFFER       local cache dir (required for CACHE=file); for CACHE=s3 it is optional transient workspace
//	TAPEBERG_CHANGER      robot | manual (default robot)
//	TAPEBERG_CHANGER_DEV  /dev/sgN for robot mode (default: auto-discover)
//	TAPEBERG_ACK_DIR      prompt/ack dir for manual mode (default /run/tapeberg)
//	TAPEBERG_TAPE_FLUSH_FILES  normal archive files per sync flush (default 200)
//	TAPEBERG_TAPE_FLUSH_BYTES  normal archive bytes per sync flush (default 32GB)
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const usageText = `tapeberg — a personal Glacier on your own tape

usage:
  tapeberg ingest <src-path> [key] [--bucket B]   stage a file for archival into B's pool (default bucket: tapeberg)
  tapeberg backup-catalog           pg_dump the catalog to tape (plain + custom in one tar); prints tool-less recovery instructions
  tapeberg restore <key> [days] [--bucket B]   queue a Glacier-style restore (default 1 day, max 30)
  tapeberg get <key> [--bucket B]    cat a restored object to stdout
  tapeberg rm <key> [--bucket B]     soft-delete an object (tape bytes reclaimed at repack)
  tapeberg tape ls [--pool P] [--state S]   list tapes: pool, state, live/dead bytes
  tapeberg tape add <barcode> [capacity] [--pool P]  register a tape (capacity like 1500GB; default 1500GB, LTO-5; pool default $TAPEBERG_POOL)
  tapeberg tape mv <barcode>... --to <pool>   move tapes (and the objects on them) to another pool/library
  tapeberg tape set-state <barcode> active|full|retired   e.g. stop writes to a tape, or retire an empty one
  tapeberg tape reuse <barcode>      put a retired, fully dead tape back in service (erase it first)
  tapeberg tape rm <barcode>... [--force]   unregister a tape from the catalog (retired, or --force for a never-written one)
  tapeberg pool ls                   list pools: tapes by state, bound buckets, usage, EC policy
  tapeberg pool add <name> [--description X]   create a pool (then run a worker with TAPEBERG_POOL=<name>)
  tapeberg pool rm <name>            remove an unused pool (no tapes, buckets or queued work)
  tapeberg pool set <name> --ec-k 2 --ec-m 1   RAIT stripe per archive (or --no-ec)
  tapeberg bucket ls                 list buckets: bound pool, owner, object counts
  tapeberg bucket create <name> --pool P [--owner UID]   create a bucket bound to pool P
  tapeberg bucket set-pool <name> <pool>   rebind: new archives go to <pool>; existing objects stay put
  tapeberg bucket rm <name>          remove a bucket that never held objects
  tapeberg user <subcommand>         manage S3 users (add/rm/ls/info/suspend/unsuspend; --full-name, --email, --admin)
  tapeberg key <subcommand>         manage S3 keys (add --uid, rm --access-key; users may hold several)
  tapeberg status                    catalog + queue summary
  tapeberg verify <bucket> [prefix] [--json] [--all]   report whether objects are durable on tape (exit 1 if any are not)
  tapeberg usage show [--uid U] [--bucket B] [--start-date T] [--end-date T]   RGW-style hourly usage JSON for billing
  tapeberg usage trim [--uid U] [--bucket B] [--start-date T] [--end-date T]   delete selected hourly rollups
  tapeberg worker                   drain archive/restore queues once (run from cron)
  tapeberg s3 [listen-addr]          serve the S3/Glacier wire protocol (default :7333)
  tapeberg doctor [--notify-test]    readiness check (catalog, drive, changer, notifier)
  tapeberg ack <what>                acknowledge a manual-changer prompt
`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "tapeberg:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if err := loadConfEnv(); err != nil {
		return fmt.Errorf("conf: %w", err)
	}
	initLogging()
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" || args[0] == "help" {
		// First-class help (issue #74): stdout, exit 0, BEFORE config
		// loading so --help works on machines with no conf at all.
		// Unknown commands below still hit stderr with exit 2.
		fmt.Print(usageText)
		return nil
	}
	cmd, rest := args[0], args[1:]

	// ack does not need the catalog or a drive.
	if cmd == "ack" {
		if len(rest) != 1 {
			return fmt.Errorf("usage: tapeberg ack <what>")
		}
		return runAck(rest[0])
	}

	cfg, err := LoadConfig()
	if err != nil {
		return err
	}

	switch cmd {
	case "ingest":
		bucket, explicit := bucketFlag(rest)
		pos := positionalArgs(rest)
		if len(pos) < 1 || len(pos) > 2 {
			return fmt.Errorf("usage: tapeberg ingest <src-path> [key] [--bucket B]")
		}
		key := filepath.Base(pos[0])
		if len(pos) == 2 {
			key = pos[1]
		}
		if key != filepath.Base(key) {
			return fmt.Errorf("key must not contain path separators (v0)")
		}
		if err := checkObjectKey(key); err != nil {
			return err
		}
		return cmdIngest(cfg, bucket, explicit, pos[0], key)

	case "restore":
		bucket, _ := bucketFlag(rest)
		pos := positionalArgs(rest)
		if len(pos) < 1 || len(pos) > 2 {
			return fmt.Errorf("usage: tapeberg restore <key> [days] [--bucket B]")
		}
		days := 1
		if len(pos) == 2 {
			days, err = strconv.Atoi(pos[1])
			if err != nil || days < 1 || days > 30 {
				return fmt.Errorf("days must be an integer 1-30")
			}
		}
		return cmdRestore(cfg, bucket, pos[0], days)

	case "get":
		bucket, _ := bucketFlag(rest)
		pos := positionalArgs(rest)
		if len(pos) != 1 {
			return fmt.Errorf("usage: tapeberg get <key> [--bucket B]")
		}
		return cmdGet(cfg, bucket, pos[0])

	case "tape":
		return cmdTape(cfg, rest)

	case "user":
		return cmdUser(cfg, rest)

	case "key":
		return cmdKey(cfg, rest)

	case "rm":
		bucket, _ := bucketFlag(rest)
		pos := positionalArgs(rest)
		if len(pos) != 1 {
			return fmt.Errorf("usage: tapeberg rm <key> [--bucket B]")
		}
		return cmdRm(cfg, bucket, pos[0])

	case "pool":
		return cmdPool(cfg, rest)

	case "bucket":
		return cmdBucket(cfg, rest)

	case "backup-catalog":
		if len(positionalArgs(rest)) > 0 {
			return fmt.Errorf("usage: tapeberg backup-catalog")
		}
		return cmdBackupCatalog(cfg, envIntDefault("TAPEBERG_BACKUP_TIMEOUT_MIN", catalogDumpTimeoutDefault))

	case "status":
		return cmdStatus(cfg)

	case "verify":
		return cmdVerify(cfg, rest)

	case "usage":
		return cmdUsage(cfg, rest)

	case "worker":
		return RunWorker(cfg)

	case "s3":
		listen := ""
		if len(rest) > 1 {
			return fmt.Errorf("usage: tapeberg s3 [listen-addr]")
		}
		if len(rest) == 1 {
			listen = rest[0]
		}
		return cmdS3Serve(cfg, listen)

	case "doctor":
		return cmdDoctor(cfg, rest)

	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n%s", cmd, usageText)
		os.Exit(2)
	}
	return nil
}

// cmdIngest copies src into the cache and queues it for tape in
// the bucket's pool — the same rule as S3 PutObject. Without --bucket it
// targets the CLI's own bucket, and refuses when that bucket's pool is
// not the one this process serves: archiving there used to follow
// TAPEBERG_POOL instead, silently filing objects under a bucket whose
// binding said otherwise.
func cmdIngest(cfg Config, bucket string, explicit bool, src, key string) error {
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	pool, err := bucketPool(db, bucket)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("bucket %q does not exist ('tapeberg bucket ls'; 'tapeberg bucket create %s --pool P')", bucket, bucket)
	}
	if err != nil {
		return err
	}
	if !explicit && pool != cfg.Pool {
		return fmt.Errorf("bucket %q archives to pool %q, but this process serves pool %q (TAPEBERG_POOL) — "+
			"pass --bucket for a bucket bound to %q ('tapeberg bucket create <name> --pool %s'), or rebind with 'tapeberg bucket set-pool %s %s'",
			bucket, pool, cfg.Pool, cfg.Pool, cfg.Pool, bucket, cfg.Pool)
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	obj, err := ingestStream(db, cfg, bucket, key, in, pool, 0)
	if err != nil {
		return err
	}
	fmt.Printf("ingested %s into bucket %s (%d bytes, sha256 %s) — queued for pool %s\n", key, bucket, obj.Size, obj.SHA256, pool)
	return nil
}

// ingestStream stages r into the cache, records the object, and queues it
// for tape. Shared by the CLI and the S3 PutObject path.
// owner 0 = system (CLI); S3 passes the uploading user.
func ingestStream(db *sql.DB, cfg Config, bucket, key string, r io.Reader, pool string, owner int64) (*Object, error) {
	return ingestStreamWithMetadata(db, cfg, bucket, key, r, pool, owner, "system", nil)
}

// ingestStreamWithMetadata is ingestStream plus the S3 x-amz-meta-*
// headers captured at PUT/CreateMultipartUpload time (issue #91).
func ingestStreamWithMetadata(db *sql.DB, cfg Config, bucket, key string, r io.Reader, pool string, owner int64, ownerUID string, meta map[string]string) (*Object, error) {
	st, err := stageStream(cfg, r)
	if err != nil {
		return nil, err
	}
	obj, err := recordStagedObject(db, bucket, key, pool, owner, ownerUID, meta, st)
	if err != nil {
		_ = deleteCacheLogged(context.Background(), cfg.uploadCache(), st.locator, "ingest catalog rollback")
		return nil, err
	}
	return obj, nil
}

// stagedObject is a fully buffered upload: the bytes are in the cache
// and hashed, but no catalog row exists yet. Cloud-tier idempotent PUTs
// use it to compare against an existing object before deciding whether
// to keep the bytes (issue #92).
type stagedObject struct {
	locator string
	size    int64
	sha256  string
	md5     string
}

// stageStream buffers r under a Tapeberg-chosen cache name and hashes it.
func stageStream(cfg Config, r io.Reader) (*stagedObject, error) {
	return stageStreamCtx(context.Background(), cfg, r)
}

func stageStreamCtx(ctx context.Context, cfg Config, r io.Reader) (*stagedObject, error) {
	obj, err := cfg.uploadCache().Put(ctx, "obj-", r)
	if err != nil {
		return nil, err
	}
	return &stagedObject{
		locator: obj.Locator,
		size:    obj.Size,
		sha256:  obj.SHA256,
		md5:     obj.MD5,
	}, nil
}

// recordStagedObject inserts the object row and its archive request in
// one transaction (issue #36).
func recordStagedObject(db *sql.DB, bucket, key, pool string, owner int64, ownerUID string, meta map[string]string, st *stagedObject) (*Object, error) {
	var obj *Object
	if err := withTx(db, func(tx *sql.Tx) error {
		o, err := insertObject(tx, bucket, key, st.size, st.sha256, st.md5, st.locator, owner, ownerUID, meta)
		if err != nil {
			return err
		}
		obj = o
		return createArchiveRequest(tx, o.ID, pool, 1)
	}); err != nil {
		return nil, err
	}
	return obj, nil
}

// cmdRestore queues a Glacier-style restore job for the object.
func cmdRestore(cfg Config, bucket, key string, days int) error {
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()

	obj, err := getObjectIn(db, bucket, key)
	if err != nil {
		return err
	}
	if obj.StorageClass == "STANDARD" && obj.DiskPath != "" {
		fmt.Printf("%s is already on disk (restored); no new request needed\n", key)
		return nil
	}
	pool, err := createRetrieveRequest(db, obj.ID, days, cfg.Pool)
	if err != nil {
		return err
	}
	fmt.Printf("restore queued for %s in pool %s (pin %d days) — the %s worker drains it\n", key, pool, days, pool)
	return nil
}

// cmdGet streams a restored object to stdout; a tape-only object refuses,
// mirroring S3 Glacier's InvalidObjectState.
func cmdGet(cfg Config, bucket, key string) error {
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()

	obj, err := getObjectIn(db, bucket, key)
	if err != nil {
		return err
	}
	// Multipart: merge at the CLI layer too — parts concatenate in order.
	if mp, err := isMultipart(db, obj.ID); err != nil {
		return err
	} else if mp {
		parts, err := listParts(db, obj.ID)
		if err != nil {
			return err
		}
		for _, p := range parts {
			if p.DiskPath == "" {
				return fmt.Errorf("InvalidObjectState: object is in storage class %s — run 'tapeberg restore %s' first", obj.StorageClass, restoreArgs(bucket, key))
			}
		}
		for _, p := range parts {
			rc, err := cfg.cacheForLocator(p.DiskPath).Get(context.Background(), p.DiskPath)
			if err != nil {
				return err
			}
			if _, err := io.Copy(os.Stdout, rc); err != nil {
				rc.Close()
				return err
			}
			rc.Close()
		}
		return nil
	}
	if obj.StorageClass != "STANDARD" || obj.DiskPath == "" {
		return fmt.Errorf("InvalidObjectState: object is in storage class %s — run 'tapeberg restore %s' first", obj.StorageClass, restoreArgs(bucket, key))
	}
	rc, err := cfg.cacheForLocator(obj.DiskPath).Get(context.Background(), obj.DiskPath)
	if err != nil {
		return err
	}
	defer rc.Close()
	if _, err := io.Copy(os.Stdout, rc); err != nil {
		return err
	}
	return nil
}

func cmdStatus(cfg Config) error {
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := printStatus(db); err != nil {
		return err
	}
	g, u, r := cfg.cache(), cfg.uploadCache(), cfg.restoreCache()
	if cacheIdentity(u) == cacheIdentity(g) && cacheIdentity(r) == cacheIdentity(g) {
		label := "cache"
		if g.Kind() == "file" {
			label = "buffer"
		}
		printCacheStatus(label, g, cacheMaxPct(g, cfg.BufferMaxPct))
		return nil
	}
	printCacheStatus("upload cache", u, cacheMaxPct(u, cfg.BufferMaxPct))
	printCacheStatus("restore cache", r, cacheMaxPct(r, cfg.BufferMaxPct))
	if cacheIdentity(g) != cacheIdentity(u) && cacheIdentity(g) != cacheIdentity(r) {
		printCacheStatus("cache", g, cacheMaxPct(g, cfg.BufferMaxPct))
	}
	return nil
}

func cacheIdentity(c Cache) string {
	endpoint := ""
	if s3, ok := c.(*s3Cache); ok {
		endpoint = s3.endpoint
	}
	return c.Kind() + "\x00" + c.Describe() + "\x00" + c.Workspace() + "\x00" + endpoint
}

func cacheMaxPct(c Cache, fallback int) int {
	if bp, ok := c.(*backpressureCache); ok {
		c = bp.Cache
	}
	if fc, ok := c.(*fileCache); ok {
		return fc.maxPct
	}
	return fallback
}

func printCacheStatus(label string, c Cache, maxPct int) {
	if c.Kind() == "file" {
		printBufferUsage(label, c.Workspace(), maxPct)
		return
	}
	fmt.Printf("%s: %s (%s backend)\n", label, c.Describe(), c.Kind())
}

func printBufferUsage(label, dir string, ceilingPct int) {
	if t, used, err := bufferUsage(dir); err != nil {
		fmt.Printf("%s: (%v)\n", label, err)
	} else {
		pct := 0
		if t > 0 {
			pct = int(used * 100 / t)
		}
		fmt.Printf("%s: %.1f/%.1f GiB (%d%% used", label, float64(used)/(1<<30), float64(t)/(1<<30), pct)
		if ceilingPct > 0 {
			fmt.Printf(", upload ceiling %d%%", ceilingPct)
		}
		fmt.Println(")")
	}
}

func envDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envIntDefault(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(key string, def bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	b, err := parseBoolText(v)
	if err != nil {
		return false, fmt.Errorf("%s: %w", key, err)
	}
	return b, nil
}

func envPositiveInt(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, v)
	}
	return n, nil
}

func envPositiveInt64(key string, def int64) (int64, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, v)
	}
	return n, nil
}

// splitCSV splits a comma-separated env value (TAPEBERG_DRIVES); empty
// entries dropped. Empty env → nil (single-drive rig).
func splitCSV(v string) []string {
	var out []string
	for _, f := range strings.Split(v, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

// parseCapacity accepts a byte count or a size with unit, e.g. 100MB,
// 1500GB, 1.5TB, 128GiB. Bare numbers are bytes.
func parseCapacity(s string) (int64, error) {
	units := []struct {
		suffix string
		mult   int64
	}{
		{"kib", 1 << 10}, {"mib", 1 << 20}, {"gib", 1 << 30}, {"tib", 1 << 40},
		{"kb", 1e3}, {"mb", 1e6}, {"gb", 1e9}, {"tb", 1e12},
	}
	s = strings.TrimSpace(s)
	for _, u := range units {
		if suffix := strings.ToLower(strings.TrimSpace(u.suffix)); strings.HasSuffix(strings.ToLower(s), u.suffix) {
			num := strings.TrimSpace(s[:len(s)-len(suffix)])
			f, err := strconv.ParseFloat(num, 64)
			if err != nil {
				return 0, fmt.Errorf("capacity %q: bad number %q", s, num)
			}
			return int64(f * float64(u.mult)), nil
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("capacity %q: expected a byte count or size like 1500GB", s)
	}
	return n, nil
}

// cmdTape manages the tape inventory.
func cmdTape(cfg Config, args []string) error {
	const usage = "usage: tapeberg tape ls [--pool P] [--state S] | add <barcode> [capacity] [--pool P] | mv <barcode>... --to <pool> | set-state <barcode> active|full|retired | reuse <barcode> | rm <barcode>... [--force]"
	if len(args) < 1 {
		return errors.New(usage)
	}
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	switch args[0] {
	case "ls":
		pool, _ := flagValue(args, "--pool")
		state, _ := flagValue(args, "--state")
		tapes, err := listTapes(db, pool, state)
		if err != nil {
			return err
		}
		for _, t := range tapes {
			st := t.State
			if t.Cleaning {
				st += " (cleaning)"
			}
			dead := t.Written - t.LiveBytes
			if dead < 0 {
				dead = 0
			}
			fmt.Printf("%s\tpool %s\t%s\t%s written of %s\t%d live file(s), %s live, %s dead\n",
				t.Barcode, t.Pool, st, humanBytes(t.Written), humanBytes(t.CapacityBytes),
				t.LiveFiles, humanBytes(t.LiveBytes), humanBytes(dead))
		}
		return nil
	case "add":
		pos := positionalArgs(args[1:])
		if len(pos) < 1 || len(pos) > 2 {
			return fmt.Errorf("usage: tapeberg tape add <barcode> [capacity] [--pool P]")
		}
		capacity := int64(1500000000000) // LTO-5 native nominal
		if len(pos) == 2 {
			if capacity, err = parseCapacity(pos[1]); err != nil {
				return err
			}
		}
		pool := cfg.Pool
		if p, ok := flagValue(args, "--pool"); ok {
			pool = p
		}
		if err := addTape(db, pos[0], pool, capacity); err != nil {
			return err
		}
		fmt.Printf("registered tape %s (pool %s, capacity hint %s — EOM is authoritative)\n", pos[0], pool, humanBytes(capacity))
		fmt.Printf("next: put it in the library that serves pool %s, then 'tapeberg doctor' there\n", pool)
		return nil
	case "mv":
		to, ok := flagValue(args, "--to")
		barcodes := positionalArgs(args[1:])
		if !ok || to == "" || len(barcodes) == 0 {
			return fmt.Errorf("usage: tapeberg tape mv <barcode>... --to <pool>")
		}
		live, err := moveTapes(db, barcodes, to)
		if err != nil {
			return err
		}
		fmt.Printf("moved %s to pool %s\n", strings.Join(barcodes, ", "), to)
		if live > 0 {
			fmt.Printf("they hold %d live file(s): the cartridge(s) must now sit in the library that serves pool %s —\n", live, to)
			fmt.Println("restores of their objects are queued there from now on")
		}
		return nil
	case "set-state":
		if len(args) != 3 {
			return fmt.Errorf("usage: tapeberg tape set-state <barcode> active|full|retired")
		}
		if err := setTapeState(db, args[1], args[2]); err != nil {
			return err
		}
		fmt.Printf("tape %s is now %s\n", args[1], args[2])
		return nil
	case "reuse":
		if len(args) != 2 {
			return fmt.Errorf("usage: tapeberg tape reuse <barcode>")
		}
		dropped, err := reuseTape(db, args[1])
		if err != nil {
			return err
		}
		fmt.Printf("tape %s is active again (empty in the catalog; %d stale placement row(s) of deleted objects dropped)\n", args[1], dropped)
		fmt.Printf("recommended before it's written: 'mt -f <drive> erase' — the deleted data is still physically on it\n")
		fmt.Println("and occupies capacity until erased (new writes append after it and stay correct)")
		return nil
	case "rm":
		// --force takes no value; positionalArgs would eat the token
		// after it, so peel it off first.
		force := false
		var toks []string
		for _, a := range args[1:] {
			if a == "--force" {
				force = true
				continue
			}
			toks = append(toks, a)
		}
		barcodes := positionalArgs(toks)
		if len(barcodes) == 0 {
			return fmt.Errorf("usage: tapeberg tape rm <barcode>... [--force]")
		}
		removed := 0
		for _, bc := range barcodes {
			dropped, detached, err := removeTape(db, bc, force)
			if err != nil {
				return err
			}
			removed++
			fmt.Printf("tape %s removed from the catalog", bc)
			if dropped > 0 {
				fmt.Printf(" (%d dead placement row(s) of deleted objects dropped)", dropped)
			}
			fmt.Println()
			if detached > 0 {
				fmt.Printf("%d past archive request(s) keep their rows but no longer name this tape\n", detached)
			}
		}
		if removed > 0 {
			fmt.Println("if any of these cartridges still sits in a library, pull it out — the next 'doctor' inventory would otherwise flag a ghost slot")
		}
		return nil
	default:
		return fmt.Errorf("unknown tape subcommand %q (have: ls add mv set-state reuse rm)", args[0])
	}
}

// ---- configuration ----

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

// LoadConfig reads and validates the environment configuration.
func LoadConfig() (Config, error) {
	c := Config{
		DBURL:            os.Getenv("TAPEBERG_DB_URL"),
		Drive:            os.Getenv("TAPEBERG_DRIVE"),
		BufferDir:        os.Getenv("TAPEBERG_BUFFER"),
		UploadBufferDir:  os.Getenv("TAPEBERG_UPLOAD_BUFFER"),
		RestoreBufferDir: os.Getenv("TAPEBERG_RESTORE_BUFFER"),
		ChangerMode:      envDefault("TAPEBERG_CHANGER", "robot"),
		ChangerDev:       os.Getenv("TAPEBERG_CHANGER_DEV"),
		AckDir:           envDefault("TAPEBERG_ACK_DIR", "/run/tapeberg"),
		Pool:             envDefault("TAPEBERG_POOL", "default"),
		Auth:             envDefault("TAPEBERG_AUTH", "builtin"),
		CacheKind:        envDefault("TAPEBERG_CACHE", "file"),
		CacheS3Endpoint:  os.Getenv("TAPEBERG_CACHE_S3_ENDPOINT"),
		CacheS3Bucket:    os.Getenv("TAPEBERG_CACHE_S3_BUCKET"),
		CacheS3Prefix:    os.Getenv("TAPEBERG_CACHE_S3_PREFIX"),
		CacheS3Region:    envDefault("TAPEBERG_CACHE_S3_REGION", "us-east-1"),
		CacheS3Key:       os.Getenv("TAPEBERG_CACHE_S3_KEY"),
		CacheS3Secret:    os.Getenv("TAPEBERG_CACHE_S3_SECRET"),
		RepackThreshold:  envIntDefault("TAPEBERG_REPACK_THRESHOLD", 50),
		TapeFullFloorPct: envIntDefault("TAPEBERG_TAPE_FULL_FLOOR_PCT", 5),
		BufferMaxPct:     envIntDefault("TAPEBERG_BUFFER_MAX_PCT", 90),
		StaleJobMinutes:  envIntDefault("TAPEBERG_STALE_JOB_MINUTES", 30),
		UploadTTLDays:    envIntDefault("TAPEBERG_UPLOAD_TTL_DAYS", 7),
		PartMinBytes:     int64(envIntDefault("TAPEBERG_PART_MIN_BYTES", 5<<20)),
		PartMaxBytes:     int64(envIntDefault("TAPEBERG_PART_MAX_BYTES", 5<<30)),
		Schema:           envDefault("TAPEBERG_SCHEMA", "public"),
		Drives:           splitCSV(os.Getenv("TAPEBERG_DRIVES")),
		S3Listen:         envDefault("TAPEBERG_S3_LISTEN", ":7333"),
		S3Key:            os.Getenv("TAPEBERG_S3_KEY"),
		S3Secret:         os.Getenv("TAPEBERG_S3_SECRET"),
	}
	pathStyle, err := envBool("TAPEBERG_CACHE_S3_PATH_STYLE", true)
	if err != nil {
		return c, err
	}
	c.CacheS3PathStyle = pathStyle
	backpressure, err := envBool("TAPEBERG_UPLOAD_BACKPRESSURE", false)
	if err != nil {
		return c, err
	}
	c.UploadBackpressure = backpressure
	billing, err := envBool("TAPEBERG_BILLING", true)
	if err != nil {
		return c, err
	}
	flushSeconds, err := envPositiveInt("TAPEBERG_BILLING_FLUSH_SECONDS", defaultBillingFlushSeconds)
	if err != nil {
		return c, err
	}
	c.Billing = billing
	c.BillingFlushSeconds = flushSeconds
	flushFiles, err := envPositiveInt("TAPEBERG_TAPE_FLUSH_FILES", defaultTapeFlushFiles)
	if err != nil {
		return c, err
	}
	flushBytes, err := envPositiveInt64("TAPEBERG_TAPE_FLUSH_BYTES", defaultTapeFlushBytes)
	if err != nil {
		return c, err
	}
	c.TapeFlushFiles = flushFiles
	c.TapeFlushBytes = flushBytes
	var missing []string
	if c.DBURL == "" {
		missing = append(missing, "TAPEBERG_DB_URL")
	}
	if c.Drive == "" {
		missing = append(missing, "TAPEBERG_DRIVE")
	}
	kind := strings.ToLower(strings.TrimSpace(c.CacheKind))
	if kind == "" {
		kind = "file"
	}
	if kind != "file" && kind != "s3" {
		return c, fmt.Errorf("TAPEBERG_CACHE must be 'file' or 's3'")
	}
	c.CacheKind = kind
	if kind == "file" && c.BufferDir == "" {
		missing = append(missing, "TAPEBERG_BUFFER")
	}
	if kind == "s3" && c.BufferDir == "" {
		// Persistent cache data lives in the bucket; this is only a
		// transient workspace for EC/repack/catalog backups.
		c.BufferDir = filepath.Join(os.TempDir(), "tapeberg-cache")
	}
	if c.ChangerMode != "robot" && c.ChangerMode != "manual" {
		return c, fmt.Errorf("TAPEBERG_CHANGER must be 'robot' or 'manual'")
	}
	if len(missing) > 0 {
		return c, fmt.Errorf("missing environment: %s", missing)
	}
	cache, err := newCache(c)
	if err != nil {
		return c, err
	}
	c.CacheStore = cache
	// Directional cache backends. UPLOAD_CACHE / RESTORE_CACHE select
	// file or s3 independently; their *_S3_* and *_BUFFER settings
	// override the generic CACHE_* values.
	uc, err := c.withCachePrefix("UPLOAD")
	if err != nil {
		return c, err
	}
	u, err := newCache(uc)
	if err != nil {
		return c, fmt.Errorf("upload cache: %w", err)
	}
	c.UploadBufferDir = uc.BufferDir
	c.UploadCacheStore = u
	rc, err := c.withCachePrefix("RESTORE")
	if err != nil {
		return c, err
	}
	r, err := newCache(rc)
	if err != nil {
		return c, fmt.Errorf("restore cache: %w", err)
	}
	c.RestoreBufferDir = rc.BufferDir
	c.RestoreCacheStore = r
	return c, nil
}

// runAck writes the manual-changer acknowledgement file.
func runAck(what string) error {
	dir := envDefault("TAPEBERG_ACK_DIR", "/run/tapeberg")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, ackFile), []byte(what), 0o644); err != nil {
		return err
	}
	fmt.Printf("acknowledged %q — the waiting worker will continue\n", what)
	return nil
}

// ---- user / key management (RGW-style; the builtin auth backend) ----

func flagValue(args []string, name string) (string, bool) {
	for i, a := range args {
		if a == name && i+1 < len(args) {
			return args[i+1], true
		}
		if strings.HasPrefix(a, name+"=") {
			return strings.TrimPrefix(a, name+"="), true
		}
	}
	return "", false
}

func hasFlag(args []string, name string) bool {
	for _, a := range args {
		if a == name || strings.HasPrefix(a, name+"=") {
			return true
		}
	}
	return false
}

func cmdUser(cfg Config, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: tapeberg user add <uid> [--full-name X] [--email Y] [--admin] | rm <uid> | ls | info <uid> | suspend <uid> | unsuspend <uid>")
	}
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	sub, rest := args[0], args[1:]
	switch sub {
	case "add":
		if len(rest) < 1 {
			return fmt.Errorf("usage: tapeberg user add <uid> [--full-name X] [--email Y] [--admin]")
		}
		uid := rest[0]
		fullName, _ := flagValue(rest, "--full-name")
		if fullName == "" {
			fullName = uid
		}
		email, _ := flagValue(rest, "--email")
		if exists, _ := dbUserExists(db, uid); exists {
			return fmt.Errorf("user %q already exists", uid)
		}
		if err := dbUserAdd(db, uid, fullName, email, hasFlag(rest, "--admin")); err != nil {
			return err
		}
		access, secret, err := dbKeyAdd(db, uid)
		if err != nil {
			return err
		}
		fmt.Printf("user %s created (full name: %s, email: %s, admin: %v)\n", uid, fullName, email, hasFlag(rest, "--admin"))
		fmt.Printf("access_key: %s\nsecret_key: %s\n", access, secret)
		fmt.Println("note: the endpoint switches from the static/env key to DB users as soon as one user exists")
		return nil
	case "rm":
		if len(rest) != 1 {
			return fmt.Errorf("usage: tapeberg user rm <uid>")
		}
		if err := dbUserRm(db, rest[0]); err != nil {
			return err
		}
		fmt.Printf("user %s removed (their keys are gone; their objects remain, owner-orphaned)\n", rest[0])
		return nil
	case "ls":
		users, err := dbUserList(db)
		if err != nil {
			return err
		}
		if len(users) == 0 {
			fmt.Println("no users (endpoint uses the static/env key, or unsigned dev mode)")
			return nil
		}
		for _, u := range users {
			admin := ""
			if u.IsAdmin {
				admin = " [admin]"
			}
			susp := ""
			if u.Suspended {
				susp = " [suspended]"
			}
			fmt.Printf("%s\t%s\t%s\t%d key(s)%s%s\n", u.UID, u.FullName, u.Email, u.Keys, admin, susp)
		}
		return nil
	case "info":
		if len(rest) != 1 {
			return fmt.Errorf("usage: tapeberg user info <uid>")
		}
		u, err := dbUserGet(db, rest[0])
		if err != nil {
			return err
		}
		fmt.Printf("uid: %s\nfull name: %s\nemail: %s\nadmin: %v\nsuspended: %v\nkeys: %d\n",
			u.UID, u.FullName, u.Email, u.IsAdmin, u.Suspended, u.Keys)
		keys, err := dbUserKeys(db, u.UID)
		if err != nil {
			return err
		}
		for _, k := range keys {
			fmt.Printf("access_key: %s\nsecret_key: %s\n", k.Access, k.Secret)
		}
		return nil
	case "suspend", "unsuspend":
		if len(rest) != 1 {
			return fmt.Errorf("usage: tapeberg user %s <uid>", sub)
		}
		if err := dbUserSetSuspended(db, rest[0], sub == "suspend"); err != nil {
			return err
		}
		verb := "suspended"
		if sub == "unsuspend" {
			verb = "unsuspended"
		}
		fmt.Printf("user %s %s\n", rest[0], verb)
		return nil
	default:
		return fmt.Errorf("unknown user subcommand %q (have: add rm ls info suspend unsuspend)", sub)
	}
}

func cmdKey(cfg Config, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: tapeberg key add --uid <uid> | rm --access-key <key>")
	}
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	switch args[0] {
	case "add":
		uid, ok := flagValue(args, "--uid")
		if !ok {
			return fmt.Errorf("usage: tapeberg key add --uid <uid>")
		}
		access, secret, err := dbKeyAdd(db, uid)
		if err != nil {
			return err
		}
		fmt.Printf("access_key: %s\nsecret_key: %s\n", access, secret)
		return nil
	case "rm":
		access, ok := flagValue(args, "--access-key")
		if !ok {
			return fmt.Errorf("usage: tapeberg key rm --access-key <key>")
		}
		if err := dbKeyRm(db, access); err != nil {
			return err
		}
		fmt.Printf("key %s removed\n", access)
		return nil
	default:
		return fmt.Errorf("unknown key subcommand %q (have: add rm)", args[0])
	}
}

// cmdRm soft-deletes an object from the CLI's 'tapeberg' bucket —
// same semantics as S3 DeleteObject: tombstone now, tape bytes
// reclaimed when the worker's repack pass rewrites the tape.
func cmdRm(cfg Config, bucket, key string) error {
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	obj, err := getObjectIn(db, bucket, key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			fmt.Printf("%s: already gone (no such object)\n", key)
			return nil
		}
		return err // transient catalog failure is not "already gone"
	}
	files, err := softDeleteObject(db, obj.ID)
	if err != nil {
		return err
	}
	for _, f := range files {
		if f != "" {
			_ = deleteCacheLogged(context.Background(), cfg.cacheForLocator(f), f, "rm "+key)
		}
	}
	fmt.Printf("%s: deleted (tombstoned; tape bytes reclaimed at repack)\n", key)
	return nil
}

// cmdPool manages pools: create/remove, and the EC/RAIT stripe shape.
func cmdPool(cfg Config, args []string) error {
	const usage = "usage: tapeberg pool ls | add <name> [--description X] | rm <name> | set <name> [--ec-k N --ec-m M | --no-ec]"
	if len(args) < 1 {
		return errors.New(usage)
	}
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	switch args[0] {
	case "ls":
		pools, err := listPools(db)
		if err != nil {
			return err
		}
		for _, p := range pools {
			ec := "single copy"
			if p.ECK > 0 {
				ec = fmt.Sprintf("RAIT %d+%d (survives %d tape loss(es))", p.ECK, p.ECM, p.ECM)
			}
			fmt.Printf("%s\t%d tape(s) (%d active, %d full, %d retired/lost)\t%d bucket(s)\t%s written of %s\t%s\n",
				p.Name, p.Tapes, p.Active, p.Full, p.Gone, p.Buckets,
				humanBytes(p.WrittenBytes), humanBytes(p.CapacityBytes), ec)
		}
		return nil
	case "add":
		if len(args) < 2 || strings.HasPrefix(args[1], "--") {
			return fmt.Errorf("usage: tapeberg pool add <name> [--description X]")
		}
		desc, _ := flagValue(args, "--description")
		if err := addPool(db, args[1], desc); err != nil {
			return err
		}
		fmt.Printf("pool %s created (single copy; 'tapeberg pool set %s --ec-k N --ec-m M' for RAIT)\n", args[1], args[1])
		fmt.Printf("next: register its tapes, bind buckets ('tapeberg bucket create <name> --pool %s'),\n", args[1])
		fmt.Printf("      and run a worker with TAPEBERG_POOL=%s on the node whose library holds those tapes\n", args[1])
		return nil
	case "rm":
		if len(args) != 2 {
			return fmt.Errorf("usage: tapeberg pool rm <name>")
		}
		if err := removePool(db, args[1]); err != nil {
			return err
		}
		fmt.Printf("pool %s removed\n", args[1])
		return nil
	case "set":
		if len(args) < 2 {
			return fmt.Errorf("usage: tapeberg pool set <name> [--ec-k N --ec-m M | --no-ec]")
		}
		pool := args[1]
		if hasFlag(args, "--no-ec") {
			if err := setPoolEC(db, pool, 0, 0); err != nil {
				return err
			}
			fmt.Printf("pool %s: erasure coding off (new archives are single-copy)\n", pool)
			return nil
		}
		k, _ := flagValue(args, "--ec-k")
		m, _ := flagValue(args, "--ec-m")
		if k == "" || m == "" {
			return fmt.Errorf("pool set needs --ec-k and --ec-m (or --no-ec)")
		}
		ki, err1 := strconv.Atoi(k)
		mi, err2 := strconv.Atoi(m)
		if err1 != nil || err2 != nil || ki < 1 || mi < 1 {
			return fmt.Errorf("--ec-k and --ec-m must be positive integers")
		}
		if err := setPoolEC(db, pool, ki, mi); err != nil {
			return err
		}
		fmt.Printf("pool %s: RAIT %d+%d — new archives stripe across %d distinct tapes; any %d tape losses survive\n",
			pool, ki, mi, ki+mi, mi)
		fmt.Println("note: the policy freezes onto each object at archive time; existing objects keep their shape")
		return nil
	default:
		return fmt.Errorf("unknown pool subcommand %q (have: ls add rm set)", args[0])
	}
}

// cmdBucket manages buckets and their pool binding from the CLI.
func cmdBucket(cfg Config, args []string) error {
	const usage = "usage: tapeberg bucket ls | create <name> --pool P [--owner UID] | set-pool <name> <pool> | rm <name>"
	if len(args) < 1 {
		return errors.New(usage)
	}
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	switch args[0] {
	case "ls":
		buckets, err := listAllBuckets(db)
		if err != nil {
			return err
		}
		for _, b := range buckets {
			pool := b.Pool
			if b.PoolMissing {
				pool += " (NO SUCH POOL — 'tapeberg bucket set-pool')"
			}
			owner := b.Owner
			if owner == "" {
				owner = "(system)"
			}
			fmt.Printf("%s\tpool %s\towner %s\t%d object(s), %s\t%d deleted\n",
				b.Name, pool, owner, b.Objects, humanBytes(b.Bytes), b.Deleted)
		}
		return nil
	case "create":
		if len(args) < 2 || strings.HasPrefix(args[1], "--") {
			return fmt.Errorf("usage: tapeberg bucket create <name> --pool P [--owner UID]")
		}
		pool, ok := flagValue(args, "--pool")
		if !ok || pool == "" {
			return fmt.Errorf("bucket create needs --pool (S3 CreateBucket binds to the endpoint's TAPEBERG_POOL; the CLI makes you choose)")
		}
		owner, _ := flagValue(args, "--owner")
		if err := createBucketCLI(db, args[1], pool, owner); err != nil {
			return err
		}
		fmt.Printf("bucket %s created, bound to pool %s\n", args[1], pool)
		return nil
	case "set-pool":
		if len(args) != 3 {
			return fmt.Errorf("usage: tapeberg bucket set-pool <name> <pool>")
		}
		queued, openUploads, err := setBucketPool(db, args[1], args[2])
		if err != nil {
			return err
		}
		fmt.Printf("bucket %s now bound to pool %s: new archives go to its tapes\n", args[1], args[2])
		fmt.Println("objects already on tape stay where they are (restores follow their tapes)")
		if queued > 0 {
			fmt.Printf("note: %d archive(s) already queued for this bucket keep their original pool\n", queued)
		}
		if openUploads > 0 {
			// Issue #39: their parts queue into the pool pinned at
			// initiation, so a rebind cannot split a live upload.
			fmt.Printf("note: %d open multipart upload(s) were pinned to the old pool — their parts keep queueing there\n", openUploads)
		}
		return nil
	case "rm":
		if len(args) != 2 {
			return fmt.Errorf("usage: tapeberg bucket rm <name>")
		}
		if err := removeBucket(db, args[1]); err != nil {
			return err
		}
		fmt.Printf("bucket %s removed\n", args[1])
		return nil
	default:
		return fmt.Errorf("unknown bucket subcommand %q (have: ls create set-pool rm)", args[0])
	}
}

// positionalArgs returns args with "--flag value" / "--flag=value" pairs
// removed. Every CLI flag takes a value.
func positionalArgs(args []string) []string {
	var out []string
	for i := 0; i < len(args); i++ {
		if strings.HasPrefix(args[i], "--") {
			if !strings.Contains(args[i], "=") {
				i++ // skip the flag's value
			}
			continue
		}
		out = append(out, args[i])
	}
	return out
}

// bucketFlag reads --bucket (default: the CLI's own bucket) and reports
// whether it was given explicitly.
func bucketFlag(args []string) (bucket string, explicit bool) {
	if b, ok := flagValue(args, "--bucket"); ok && b != "" {
		return b, true
	}
	return cliBucket, false
}

// restoreArgs renders the restore command a user should run.
func restoreArgs(bucket, key string) string {
	if bucket == cliBucket {
		return key
	}
	return key + " --bucket " + bucket
}
