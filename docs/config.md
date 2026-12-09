# Configuration reference

Every setting is a `TAPEBERG_*` environment variable. Any of them can
instead live in a conf file as `key = value`, where the key is the
variable name minus the `TAPEBERG_` prefix (case-insensitive; `-` and
`_` are interchangeable):

```ini
# /etc/tapeberg.conf   (chmod 600 — it carries credentials)
db_url  = postgres://tapeberg:***@127.0.0.1:5432/tapeberg
drive   = /dev/nst0
buffer  = /var/lib/tapeberg
changer = manual
```

**Lookup:** `/etc/tapeberg.conf`, then `~/.config/tapeberg.conf`; all
files that exist are read, in that order. Setting `TAPEBERG_CONF=<path>`
**replaces** that search list with the one file — that is how one
machine runs several workers with different hardware (see
[model.md](model.md#two-libraries-on-one-node)). A missing default file
is skipped, but the explicit one **must exist**: a typo in
`TAPEBERG_CONF` is an error (`TAPEBERG_CONF=…: no such file or
directory`), not a silent fallback to the environment and built-in
defaults.

**Comments** are whole lines starting with `#`. There are no trailing
comments: in `s3_listen = 127.0.0.1:7333  # temp`, everything after
`=` (the `# temp` included) is the value. `#` is not special inside a
value, so a password containing one needs no quoting.

**Precedence:** environment > conf file > built-in default. A conf file
never overrides a variable already set in the environment, and when
two files set the same key the first one read wins.

Everything here is **per node**: device paths, the buffer, and which
pool a process serves. Logical settings (pools, buckets, EC policy)
live in the catalog — see [model.md](model.md).

## Catalog, hardware, buffer

| Key | Default | Meaning |
|---|---|---|
| `DB_URL` | — **required** | PostgreSQL URL of the catalog ([database.md](database.md)) |
| `SCHEMA` | `public` | Catalog schema used by `backup-catalog`'s `pg_dump -n`. Keep it in sync with the `search_path` the rest of the binary uses; set it to run a second catalog in one database. |
| `DRIVE` | — **required** | Non-rewinding tape device used for every single-stream read/write. Robot mode: must be the library's **DTE 0** drive. Required by *every* command (even `s3` and `user`), so set it on endpoint-only nodes too. Use the stable `/dev/tape/by-id/scsi-<serial>-nst` name, not `/dev/nstN` (see *Stable device names* below). |
| `DRIVES` | unset (= `DRIVE` only) | All of the library's drives, comma-separated, **in DTE order**. Used for parallel RAIT shard writes; the first entry should equal `DRIVE`. |
| `BUFFER` | — | Generic local staging directory for `CACHE=file` (required). For `CACHE=s3` it is only the transient workspace for EC/repack/catalog backups and defaults to `$TMPDIR/tapeberg-cache`; persistent cache bytes live in the bucket. It is the fallback for both `UPLOAD_BUFFER` and `RESTORE_BUFFER`. |
| `UPLOAD_CACHE` | `CACHE` | Upload-side cache backend: `file` or `s3`. Overrides `CACHE` for uploads only. |
| `RESTORE_CACHE` | `CACHE` | Restore-side cache backend: `file` or `s3`. Overrides `CACHE` for restored/pinned bytes only. |
| `UPLOAD_BUFFER` | `BUFFER` | Upload-side directory. For an upload backend of `file`, this is the cache root; for `s3`, it is only the transient workspace. |
| `RESTORE_BUFFER` | `BUFFER` | Restore-side directory. For a restore backend of `file`, this is the cache root; for `s3`, it is only the transient workspace. |
| `CHANGER` | `robot` | `robot` (autochanger via `mtx`) or `manual` (a human loads tapes when pinged, then runs `tapeberg ack`). |
| `CHANGER_DEV` | auto-discovered | Robot mode: the changer for `mtx -f`. Unset = the first `mediumx` device `lsscsi -g` lists — fine with one library, ambiguous with two. Set it to the changer's `/dev/tape/by-id/…-changer` name. **Not** `/dev/schN`: `mtx` fails on it (`READ ELEMENT STATUS Command Failed`). |
| `ACK_DIR` | `/run/tapeberg` | Manual mode: where the worker writes its prompt and `tapeberg ack` writes the acknowledgement. |
| `POOL` | `default` | The tape pool this process serves. A **worker** drains only this pool's queues and writes only to this pool's tapes. The **S3 endpoint** binds *new* buckets to it. The **CLI**'s `tape add` uses it unless `--pool` is given; `ingest` archives into the target bucket's pool and, without `--bucket`, refuses if the `tapeberg` bucket's pool differs from this one. |

## Cache backend

`CACHE` selects the default cache backend. `UPLOAD_CACHE` and
`RESTORE_CACHE` override it independently, so uploads can stage on fast
NVMe while restores/pins use an S3 bucket:

```ini
cache           = file
buffer          = /var/lib/tapeberg   # generic fallback + worker lock
upload_buffer   = /nvme/tapeberg      # upload cache root (optional)

restore_cache   = s3
restore_buffer  = /var/lib/tapeberg/restore-work  # transient workspace
restore_cache_s3_endpoint = http://127.0.0.1:3900
restore_cache_s3_bucket   = tapeberg-restore
restore_cache_s3_key      = ...
restore_cache_s3_secret   = ...
```

Each direction has its own full set of cache settings: `UPLOAD_CACHE`,
`UPLOAD_BUFFER`, `UPLOAD_CACHE_S3_ENDPOINT`, `UPLOAD_CACHE_S3_BUCKET`,
`UPLOAD_CACHE_S3_PREFIX`, `UPLOAD_CACHE_S3_REGION`, `UPLOAD_CACHE_S3_KEY`,
`UPLOAD_CACHE_S3_SECRET`, and `UPLOAD_CACHE_S3_PATH_STYLE`; the
`RESTORE_`-prefixed equivalents work the same way. Any setting that is
not overridden falls back to the generic `CACHE` / `BUFFER` /
`CACHE_S3_*` value. The worker lock and generic transient workspace stay
under `BUFFER`.

Every `CACHE*` key works in the conf file as well as the environment:
`cache_s3_endpoint = http://...` is equivalent to
`TAPEBERG_CACHE_S3_ENDPOINT=http://...` (environment wins if both are set).
The directional `UPLOAD_CACHE_*` / `RESTORE_CACHE_*` and
`UPLOAD_BACKPRESSURE` keys work the same way.

| Key | Default | Meaning |
|---|---|---|
| `CACHE` | `file` | `file` (local directory, see `BUFFER`) or `s3` (S3-compatible object storage). |
| `CACHE_S3_ENDPOINT` | — **required for `s3`** | `http://host:port` or `https://host:port`. A bare host:port defaults to HTTP. |
| `CACHE_S3_BUCKET` | — **required for `s3`** | Existing bucket for cache objects. Tapeberg does not create it. |
| `CACHE_S3_KEY`, `CACHE_S3_SECRET` | unset | Access key and secret for the bucket. |
| `CACHE_S3_REGION` | `us-east-1` | SigV4 region; use the region your S3 service expects (for Garage, its configured region). |
| `CACHE_S3_PREFIX` | unset | Optional key prefix, e.g. `tapeberg/cache/`. A trailing slash is added automatically. |
| `CACHE_S3_PATH_STYLE` | `true` | Path-style bucket addressing (`endpoint/bucket/key`). Set `false` only if the service requires virtual-hosted-style addressing. |

The catalog stores the resulting locator in `objects.disk_path` / `object_parts.disk_path`: an absolute path for the file backend, or `s3://bucket/key` for S3. No schema migration is needed. `CACHE=s3` still uses a local **workspace** for operations that need a real file (EC shards, repack, catalog dumps); it defaults to `$TMPDIR/tapeberg-cache`, or set `BUFFER` to relocate it. Do not point that workspace at `/var/lib/tapeberg` unless you want transient files there.

Example for a local Garage/MinIO/RGW service:

```ini
cache               = s3
cache_s3_endpoint   = http://127.0.0.1:3900
cache_s3_bucket     = tapeberg-cache
cache_s3_region     = garage
cache_s3_key        = ...
cache_s3_secret     = ...
```

`tapeberg doctor` checks the selected backend: directory writability for `file`, bucket existence for `s3`.

## Stable device names

Kernel numbering is not stable: `/dev/nstN` and `/dev/sgN` are handed
out in probe order and reshuffle across reboots and driver reloads (the
reference rig's VTL drives at SCSI targets 1/2/3 have come up as
nst1/nst2/nst3 one day and nst3/nst1/nst2 the next). A config naming
`/dev/nst1` then silently points at a *different drive* — fatal for
`DRIVES`, where position N must be DTE N.

udev keeps serial-number links that never move, under `/dev/tape/by-id/`
(`ls -l /dev/tape/by-id/` lists them):

| For | Use | Example (reference rig) |
|---|---|---|
| a drive (`DRIVE`, `DRIVES`) | `scsi-<serial>-nst` — the **`-nst`** (non-rewinding) link | `/dev/tape/by-id/scsi-TB-DRIVE01-nst` |
| the changer (`CHANGER_DEV`) | `scsi-<vendor_model_serial>-changer` | `/dev/tape/by-id/scsi-SSPECTRA_PYTHON_TAPEBERG1-changer` |

Drive links need a binary with #21 (resolves the link before reading
the loaded tape's barcode); older binaries read no barcode through a
link, which blinds the manual changer's wrong-tape check.

To find which drive is which DTE, load a tape into each element in turn
and see which device comes online:

```sh
CH=/dev/tape/by-id/scsi-SSPECTRA_PYTHON_TAPEBERG1-changer
mtx -f $CH load <slot> 0     # DTE 0
for d in /dev/tape/by-id/*-nst; do mt -f $d status 2>/dev/null | grep -q ONLINE && echo "DTE 0 = $d"; done
mtx -f $CH unload <slot> 0   # repeat for 1, 2, …
```

## Policy

| Key | Default | Meaning |
|---|---|---|
| `REPACK_THRESHOLD` | `50` | Percent of a tape's written bytes that must be dead (deleted objects) before the worker repacks it. |
| `UPLOAD_TTL_DAYS` | `7` | Multipart uploads neither completed nor aborted after this many days are tombstoned. `0` disables the sweep. |
| `PART_MIN_BYTES` | `5242880` (5 MiB) | Smallest accepted multipart part (all but the last), enforced at CompleteMultipartUpload. Raise it on real tape (64–128 MiB keeps LTO streaming). |
| `PART_MAX_BYTES` | `5368709120` (5 GiB) | Largest accepted part, rejected per UploadPart. |
| `TAPE_FLUSH_FILES` | `200` | CTA-style normal-archive batching: write this many files with immediate filemarks, then one synchronous `MTWEOF 0` barrier, then finalize catalog/cache state. The worker also flushes at end of queue and before tape changes. `1` restores per-file synchronous flushing. |
| `TAPE_FLUSH_BYTES` | `32000000000` (32 GB) | Byte half of the same threshold; whichever of files/bytes is reached first triggers the flush. EC shards use their own per-shard synchronous path. |
| `STALE_JOB_MINUTES` | `30` | In-flight jobs (archives `assigned`, restores `restoring`) whose `assigned_at` is older than this are reaped back to `pending` at worker startup, which then redoes them in the same pass. Recovers a worker killed mid-job without manual SQL; `0` reaps any in-flight row (single-worker rigs). |
| `TAPE_FULL_FLOOR_PCT` | `5` | Percent of a tape's capacity that must remain FREE for pickTape to hand it new writes; below that the tape counts as "full enough" and is skipped unless nothing else fits (manual changers shouldn't be asked to swap tapes for the last dribble, and `written_bytes` drifts a few percent from real media). `0` disables the floor. |
| `BUFFER_MAX_PCT` | `90` | `CACHE=file` only: refuse uploads (S3: `507 InsufficientStorage`, answered on the request headers before the body drains) once the filesystem the upload cache lives on is this percent full. The S3 backend has no local-disk ceiling; `BUFFER_MAX_PCT` is ignored there. `0` disables. |
| `UPLOAD_BACKPRESSURE` | `false` | When true, an upload that hits the `BUFFER_MAX_PCT` ceiling waits for the worker to free cache space instead of failing with `507`. The client naturally slows or pauses (tar pipes block, s3cmd stops reading stdin); each wait is logged. Off by default to preserve fail-fast behavior. Has no effect when `BUFFER_MAX_PCT=0` or for `CACHE=s3`. |

## S3 endpoint

| Key | Default | Meaning |
|---|---|---|
| `S3_LISTEN` | `:7333` | Listen address for `tapeberg s3` (a positional argument overrides it). |
| `AUTH` | `builtin` | Auth backend. `builtin` = users and keys in the catalog. |
| `S3_KEY`, `S3_SECRET` | unset | Legacy static key pair, used only while the catalog has **no** users. With neither set and no users, the endpoint runs unsigned (dev mode). |
| `S3_DEBUG` | unset | Legacy alias for `LOG_LEVEL=debug` when `LOG_LEVEL` is unset: log SigV4 canonical requests when signature checks fail. |

## Billing / usage accounting

| Key | Default | Meaning |
|---|---|---|
| `BILLING` | `true` | Record hourly per-user/per-bucket usage rollups for `tapeberg usage show`. `false` skips all accounting writes in the S3 endpoint and worker; existing rollups remain readable and `usage show`/`trim` still work. |
| `BILLING_FLUSH_SECONDS` | `300` | How long the S3 endpoint aggregates request counters in memory before flushing one batch per dirty key to PostgreSQL. A graceful shutdown flushes immediately; SIGKILL can lose up to this many seconds. |

## Logging

| Key | Default | Meaning |
|---|---|---|
| `LOG_LEVEL` | `info` | Operational log verbosity for the worker and S3 service: `debug`, `info`, `warn`, `error`. Every line carries an ISO-8601 timestamp and a level token; interactive CLI output is unaffected. At `info`, the worker reports queue depth, per-file tape writes, flush boundaries, restores, repack and RAIT progress, and failed archive/restore requests. `debug` adds cache/scratch operations, tape session positions, and S3 client (4xx) errors. Failed cache deletions always surface at `warn`. |

## Catalog backup

| Key | Default | Meaning |
|---|---|---|
| `BACKUP_TIMEOUT_MIN` | `30` | Wall-clock cap for `tapeberg backup-catalog` waiting for its dump to reach tape before it prints recovery instructions. `0` disables the cap. |

## Notifications (manual changer)

Any mix; all optional. `tapeberg doctor --notify-test` sends a test message.

| Key | Meaning |
|---|---|
| `TELEGRAM_TOKEN`, `TELEGRAM_CHAT` | Telegram bot token and chat id |
| `WEBHOOK_URL` | POSTs `{"text": ...}` (Slack incoming-webhook shape) |
| `WEBHOOK_TOKEN` | Optional bearer token for the webhook |

## Meta

| Key | Meaning |
|---|---|
| `CONF` | Path of the one conf file to read, replacing the default search list. Environment only — it can't be set from inside a conf file. |
