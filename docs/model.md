# Pools, buckets, tapes and hardware

How Tapeberg decides which tapes an object lands on, and which drive
reads them back. Read this before adding a pool, a library, or a
second machine.

## Two layers

Tapeberg splits its world in two, and the split is deliberate:

| Layer | Lives in | Holds | Scope |
|---|---|---|---|
| **Logical** | the catalog (PostgreSQL) | pools, tapes and their pool membership, buckets and their pool binding, objects, EC policy, the archive/restore queues | shareable — one catalog can eventually serve several nodes |
| **Physical** | the node config (`/etc/tapeberg.conf` + `TAPEBERG_*` env) | tape devices, the changer, which pool this process serves, the staging buffer | per machine (per process, really) |

Hardware never goes in the catalog: device paths like `/dev/nst0` and
`/dev/sch0` only mean something on the machine that owns them, so a
catalog shared between nodes cannot hold them. The catalog says *what
belongs together*; each node's config says *what this box can reach*.

```
            catalog (logical)                    node config (physical)
  ┌────────────────────────────────────┐      ┌──────────────────────────┐
  │ bucket ──binds──▶ pool ◀── tape    │      │ TAPEBERG_POOL   = vtl    │
  │                    │  (member of)  │◀─────│ TAPEBERG_DRIVE  = nst1   │
  │                    └─ EC policy    │serves│ TAPEBERG_DRIVES = nst1-3 │
  │ archive/restore requests carry a   │      │ TAPEBERG_CHANGER = robot │
  │ pool; workers drain only their own │      │ TAPEBERG_CHANGER_DEV     │
  └────────────────────────────────────┘      └──────────────────────────┘
```

## Who decides each link

| Link | Stored in | Set by | How to change it today |
|---|---|---|---|
| bucket → pool | `buckets.pool` | S3 **CreateBucket**: the bucket binds to the creating endpoint's `TAPEBERG_POOL`. `tapeberg bucket create <name> --pool P` binds explicitly. The CLI's own bucket, `tapeberg`, is seeded into `default`. | `tapeberg bucket set-pool <bucket> <pool>` |
| tape → pool | `tapes.pool_id` | `tapeberg tape add <barcode> [--pool P]` (default: the invoking environment's `TAPEBERG_POOL`) | `tapeberg tape mv <barcode>... --to <pool>` |
| pool → EC policy | `tape_pools.ec_k/ec_m` | `tapeberg pool set <pool> --ec-k K --ec-m M` / `--no-ec` | CLI |
| pool → drives/library | node config | a worker process serves exactly the pool in its `TAPEBERG_POOL`, using its `TAPEBERG_DRIVE(S)` and changer | edit that process's config |
| pool itself | `tape_pools` | seed (`default`), migration 0004 (`vtl`), `tapeberg pool add <name>` | `tapeberg pool rm <name>` (only when unused) |

## The rules the code follows

- **One worker process = one pool = one library.** `tapeberg worker`
  drains only requests whose `pool` equals its `TAPEBERG_POOL`, and
  picks tapes only from that pool. Nothing else connects a pool to
  hardware.
- **Archive requests are stamped with the bucket's pool when queued**,
  from S3 (PutObject, multipart parts) and the CLI alike
  (`tapeberg ingest … --bucket B`; default bucket `tapeberg`). Without
  `--bucket`, the CLI refuses when the `tapeberg` bucket's pool isn't
  the shell's `TAPEBERG_POOL`, rather than guess which one was meant.
- **Restore requests go where the object's tapes are.** The pool is
  resolved from the object's tape placement; the bucket's pool (S3) or
  `TAPEBERG_POOL` (CLI) is only the fallback for an object not yet on
  tape. A worker that finds a request whose tapes belong to another
  pool hands it to that pool instead of loading anything.
- **Every tape in a pool must be reachable by the library serving
  it.** Robot mode: the tape sits in that changer's slots (Tapeberg
  finds it by barcode with `mtx status`). Manual mode: a human can
  fetch it when the worker pings.
- **Drive roles:**
  - `TAPEBERG_DRIVE` is the drive for single-stream I/O — every
    non-EC archive, every restore, every repack read. In robot mode it
    must be the **DTE 0** device: Tapeberg loads with `mtx load <slot>`,
    which targets data transfer element 0.
  - `TAPEBERG_DRIVES` lists *all* the library's drives in DTE order
    (`/dev/nst1,/dev/nst2,/dev/nst3` = DTE 0,1,2). It is used only for
    RAIT shard writes, one shard stream per drive. Its first entry
    should be the same device as `TAPEBERG_DRIVE`. Unset = single
    drive, shards written one after another.
- **The S3 endpoint is not tied to one pool for writes.** It accepts
  PutObject for buckets in *any* pool; its `TAPEBERG_POOL` only
  decides where **new** buckets bind.
- **The worker lock is per cache workspace**
  (`$TAPEBERG_BUFFER/.worker.lock` for the file backend, or the
  transient workspace for the S3 backend). Two workers sharing a
  workspace serialise; workers with separate workspaces run in parallel.
- **Staged files are referenced by a cache locator** (`objects.disk_path`,
  `object_parts.disk_path`). The file backend stores an absolute path
  that any process *on the same machine* can read; the S3 backend
  stores `s3://bucket/key`, which any node with the bucket credentials
  can read.
- **Normal archive writes are batched behind a tape flush barrier.**
  The worker writes one immediate filemark (`MTWEOFI`) per object/part,
  then issues one `MTWEOF 0` after the configured file/byte batch (and
  at tape changes/end of queue). Only after that barrier does it commit
  `tape_files`, mark the request written, clear the cache locator, and
  delete the staged bytes. A crash before the barrier leaves the cache
  copy and pending request for retry; catalog/cache updates for each
  placement are also one transaction. EC shards keep their own
  per-shard synchronous path.

## Recipes

### Add a pool

```sh
tapeberg pool add offsite --description "second copy set"
tapeberg tape add TB0101L5 1500GB --pool offsite          # repeat per tape
tapeberg bucket create photos-offsite --pool offsite
tapeberg pool ls
```

Then give the pool a worker (next recipe). From the CLI,
`tapeberg ingest file.tar --bucket photos-offsite` archives into it.

### Two libraries on one node

The reference rig does this: the real LTO-5 (manual changer, pool
`default`) and the mhvtl VTL (robot, three drives, pool `vtl`). Give
each library its own conf file **and its own buffer directory**, and one
cron line each:

```ini
# /etc/tapeberg.conf — the real drive
db_url  = postgres://tapeberg:***@127.0.0.1:5432/tapeberg
pool    = default
drive   = /dev/tape/by-id/scsi-HU1325W88B-nst
changer = manual
buffer  = /var/lib/tapeberg
```

```ini
# /etc/tapeberg-vtl.conf — the VTL (DTE 0/1/2 = TB-DRIVE01/02/03)
db_url      = postgres://tapeberg:***@127.0.0.1:5432/tapeberg
pool        = vtl
drive       = /dev/tape/by-id/scsi-TB-DRIVE01-nst
drives      = /dev/tape/by-id/scsi-TB-DRIVE01-nst,/dev/tape/by-id/scsi-TB-DRIVE02-nst,/dev/tape/by-id/scsi-TB-DRIVE03-nst
changer     = robot
changer_dev = /dev/tape/by-id/scsi-SSPECTRA_PYTHON_TAPEBERG1-changer
buffer      = /var/lib/tapeberg-vtl
```

Name devices by their `/dev/tape/by-id/` serial links, never
`/dev/nstN` / `/dev/sgN`: kernel numbering reshuffles across reboots,
and a stale number silently means a different drive
([config.md](config.md#stable-device-names)).

```cron
* * * * * root /usr/local/bin/tapeberg worker >>/var/log/tapeberg.log 2>&1
* * * * * root TAPEBERG_CONF=/etc/tapeberg-vtl.conf /usr/local/bin/tapeberg worker >>/var/log/tapeberg-vtl.log 2>&1
```

`TAPEBERG_CONF` *replaces* the default conf search path, so the VTL
worker never reads `/etc/tapeberg.conf`. Separate buffers keep the two
workers from blocking each other on the buffer lock. One S3 endpoint is
enough for both pools (see the rules above).

### Bind a bucket to a different pool

```sh
tapeberg bucket set-pool photos offsite
```

That changes where **new** archives go. Objects already on tape stay on
the old pool's tapes, and restores still find them there (they follow
placement). Archives already queued keep the pool they were queued
for; the command says how many. `tapeberg bucket ls` shows every
binding and flags one that names a pool that doesn't exist.

### Move tapes to another pool (library)

```sh
tapeberg tape ls --pool default
tapeberg tape mv TB0101L5 TB0102L5 --to offsite
```

Then physically move the cartridges to the library serving `offsite`.
Restores of their objects queue there from then on (restores follow
the tape). An object's bytes must stay within one pool, so tapes that
share objects (RAIT shard sets, multipart objects spread over tapes)
move together: `tape mv` refuses a set that would split one, naming
the objects. It also refuses a tape with an archive being written to
it or a restore reading from it.

### Reuse a retired tape

Repack moves the live files off a mostly-dead tape and marks it
`retired`. To put the cartridge back in service:

```sh
mt -f /dev/tape/by-id/scsi-<serial>-nst erase   # recommended; hours on LTO-5
tapeberg tape reuse TB0007L5
```

`tape reuse` accepts only a retired tape with no live files. It drops
the stale placements of deleted objects and resets the tape to an empty
`active` one. Skipping the erase is safe: writes position by the drive's
own end-of-data, so new files append after the old ones and read back
correctly. But the deleted data stays physically on the tape and keeps
using its capacity. `tape set-state <barcode> full|active|retired` covers
the remaining manual moves (stop writes, resume them, retire an empty
tape).

## Caveats (known gaps)

- **Older catalogs may hold mixed buckets.** Before `--bucket`, CLI
  ingest archived to `TAPEBERG_POOL` whatever the `tapeberg` bucket's
  binding said, so that bucket can hold objects on several pools'
  tapes. Restores still find them (they follow placement).
- **`bucket rm` only removes buckets that never held objects.** Deleted
  objects keep their catalog row as a tombstone, so a bucket that held
  anything can't be dropped yet.
- **No `lost` handling.** `tape set-state` offers active/full/retired
  only; nothing yet re-archives objects whose only copy was on a tape
  that's gone.
- **One library per process.** A node with several libraries needs a
  conf file and a cron line per library (recipe above).

## Sharing one catalog between nodes (not yet safe)

The logical/physical split is what makes a shared catalog possible,
but two things still assume a single node:

- **Queue claims are not atomic.** A worker reads pending requests,
  then marks them `assigned` with a plain `UPDATE`; the only mutual
  exclusion is the node-local buffer lock. Two nodes serving the same
  pool would process the same request twice.
- **Migration state is unreliable** (see `docs/database.md`), so nodes
  can't check they agree on the schema.

With `CACHE=file`, staged and restored copies are also node-local:
`disk_path` is an absolute path on whichever machine staged or restored
the object, so a second node's endpoint would try to open a path that
doesn't exist there. `CACHE=s3` removes that limitation — locators are
`s3://bucket/key` and the bucket can be shared — but it does **not**
make multi-node workers safe until queue claims are atomic.

Until those are fixed, give each pool exactly one node.
