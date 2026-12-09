#!/usr/bin/env bash
# Tapeberg end-to-end test against the mhvtl dev rig.
#
# Exercises the full basic loop:
#   ingest -> worker archive (incl. a tape swap + EOM retry)
#   -> restore from tape 1 (filemark seek) and tape 2
#   -> byte-identical get
#   -> pin expiry sweep back to GLACIER
#   -> manual-changer mode with a scripted "human" ack
#
# Prereqs: mhvtl.target up, PostgreSQL catalog migrated+seeded, .env
# with TAPEBERG_DB_URL, lsscsi/mtx/mt in PATH, go toolchain.

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d /tmp/tapeberg-e2e.XXXXXX)
BIN="$WORK/tapeberg"
trap 'rc=$?; rm -rf "$WORK"; scratch_catalog_exit $rc' EXIT

say() { printf '\n=== %s ===\n' "$*"; }
fail() { printf '\nE2E FAIL: %s\n' "$*" >&2; exit 1; }
. "$ROOT/test/scratch-catalog.sh"

say "building tapeberg"
cd "$ROOT"
go build -o "$BIN" . || fail "build failed"

say "discovering VTL devices"
CHANGER_DEV=$(lsscsi -g | awk '$2=="mediumx"{print $NF}')
ST=$(lsscsi -g | awk '$2=="tape" && $3=="IBM"{print $(NF-1); exit}')
DRIVE=${ST/\/st/\/nst}
[ -n "$CHANGER_DEV" ] || fail "no mediumx device — is mhvtl up?"
[ -n "$DRIVE" ] || fail "no VTL tape drive found"
echo "changer=$CHANGER_DEV drive=$DRIVE"

set -a; . "$ROOT/.env"; set +a
# Hermetic: this test's "human" is a script, not a phone. Never read the
# host's /etc/tapeberg.conf, and strip notification credentials so the
# manual-mode section cannot ping a real human.
export TAPEBERG_CONF=/dev/null
unset TAPEBERG_TELEGRAM_TOKEN TAPEBERG_TELEGRAM_CHAT TAPEBERG_WEBHOOK_URL TAPEBERG_WEBHOOK_TOKEN
export TAPEBERG_DRIVE="$DRIVE"
export TAPEBERG_CHANGER=robot
export TAPEBERG_CHANGER_DEV="$CHANGER_DEV"
export TAPEBERG_POOL=vtl
export TAPEBERG_BUFFER="$WORK/buffer"
mkdir -p "$TAPEBERG_BUFFER"

say "isolating the catalog (scratch schema — the real catalog's rows are never touched)"
scratch_catalog_up

say "schema.sql matches db/migrations"
command -v pg_dump >/dev/null || fail "pg_dump not installed"
CHK_SCHEMA=tapeberg_e2e_schemachk
PGOPTIONS= psql "$TAPEBERG_DB_URL" -Xq -c "DROP SCHEMA IF EXISTS $CHK_SCHEMA CASCADE" >/dev/null
PGOPTIONS= psql "$TAPEBERG_DB_URL" -Xq -c "CREATE SCHEMA $CHK_SCHEMA" >/dev/null \
  || fail "schema-check: cannot create $CHK_SCHEMA"
PGOPTIONS="-c search_path=$CHK_SCHEMA" psql "$TAPEBERG_DB_URL" -Xq -v ON_ERROR_STOP=1 -f "$ROOT/schema.sql" >/dev/null \
  || fail "schema.sql does not apply"
norm_dump() {
  pg_dump "$TAPEBERG_DB_URL" --schema-only --no-owner --no-privileges -n "$1" \
    | sed -e "s/$1\.//g" -e "s/; Schema: $1;/; Schema: -;/g" \
    | grep -v "^SELECT pg_catalog.set_config" | grep -v "^-- Dumped" \
    | grep -v "^-- Name: $1; Type: SCHEMA" | grep -v "^CREATE SCHEMA $1;" \
    | grep -v 'connect' | grep -v 'restrict'
}
# The scratch schema was just built from migrations+seed; a schema-only
# dump is therefore exactly the migrations' DDL. If schema.sql drifted,
# this fails after anyone edits a migration without regenerating
# (scripts/gen-schema.sh).
norm_dump "$SCRATCH_SCHEMA" | diff - <(norm_dump "$CHK_SCHEMA") > "$WORK/schema-diff" \
  || fail "schema.sql has drifted from db/migrations — run scripts/gen-schema.sh (diff in $WORK/schema-diff)"
PGOPTIONS= psql "$TAPEBERG_DB_URL" -Xq -c "DROP SCHEMA IF EXISTS $CHK_SCHEMA CASCADE" >/dev/null
echo "schema.sql matches the migrations"
PSQL="psql $TAPEBERG_DB_URL -tAq"

say "blanking VTL media (erase prior test data — capacity persists otherwise)"
mtx -f "$CHANGER_DEV" unload >/dev/null 2>&1 || true  # tolerate a leftover load
for bc in TB0001L5 TB0002L5 TB0003L5; do
  slot=$(mtx -f "$CHANGER_DEV" status | grep "VolumeTag=$bc" | sed 's/.*Storage Element \([0-9]*\):Full.*/\1/')
  mtx -f "$CHANGER_DEV" load "$slot" >/dev/null
  sleep 1
  mt -f "$DRIVE" rewind
  mt -f "$DRIVE" erase
  mt -f "$DRIVE" rewind
  mtx -f "$CHANGER_DEV" unload >/dev/null
done

say "resetting catalog to a clean slate (vtl pool + e2e keys only — never the real rig's rows)"
$PSQL -c "DELETE FROM retrieve_requests WHERE object_id IN (SELECT id FROM objects WHERE key LIKE 'e2e-%');
DELETE FROM archive_requests WHERE object_id IN (SELECT id FROM objects WHERE key LIKE 'e2e-%');
DELETE FROM tape_files WHERE tape_id IN (SELECT id FROM tapes WHERE pool_id=(SELECT id FROM tape_pools WHERE name='vtl'));
UPDATE tapes SET state='active', written_bytes=0 WHERE pool_id=(SELECT id FROM tape_pools WHERE name='vtl');
UPDATE tape_pools SET ec_k=NULL, ec_m=NULL;
DELETE FROM objects WHERE key LIKE 'e2e-%';" >/dev/null

say "generating 5 x 20MiB incompressible files (forces EOM + tape swap)"
for i in 1 2 3 4 5; do
  dd if=/dev/urandom of="$WORK/src$i" bs=1M count=20 status=none
done

say "CLI ingest follows the bucket's pool"
# The scratch catalog's 'tapeberg' bucket is seeded into 'default'; this
# rig's worker serves 'vtl'. Ingesting without --bucket must refuse the
# mismatch rather than file a vtl archive under a default-bound bucket.
if "$BIN" ingest "$WORK/src1" e2e-mismatch 2>"$WORK/mismatch"; then fail "ingest into a bucket bound to another pool must be refused"; fi
grep -- '--bucket' "$WORK/mismatch" >/dev/null || fail "mismatch refusal should point at --bucket: $(cat "$WORK/mismatch")"
echo "  refused: $(cat "$WORK/mismatch")"
"$BIN" bucket set-pool tapeberg vtl >/dev/null || fail "rebind tapeberg -> vtl (scratch catalog)"

say "ingesting 5 objects"
for i in 1 2 3 4 5; do "$BIN" ingest "$WORK/src$i" "e2e-file$i"; done
p=$($PSQL -c "SELECT count(*) FROM archive_requests r JOIN objects o ON o.id=r.object_id WHERE r.state='pending' AND o.key LIKE 'e2e-%'")
[ "$p" = 5 ] || fail "expected 5 pending archive requests, got $p"

say "worker pass 1: drain the archive queue"
"$BIN" worker

n1=$($PSQL -c "SELECT count(*) FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id WHERE t.barcode='TB0001L5'")
n2=$($PSQL -c "SELECT count(*) FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id WHERE t.barcode='TB0002L5'")
[ "$n1" = 4 ] || fail "expected 4 objects on TB0001L5, got $n1"
[ "$n2" = 1 ] || fail "expected 1 object on TB0002L5, got $n2"
s=$($PSQL -c "SELECT state FROM tapes WHERE barcode='TB0001L5'")
[ "$s" = full ] || fail "TB0001L5 should be state=full after EOM, got '$s'"
w=$($PSQL -c "SELECT count(*) FROM archive_requests r JOIN objects o ON o.id=r.object_id WHERE r.state='written' AND o.key LIKE 'e2e-%'")
[ "$w" = 5 ] || fail "expected 5 written e2e requests, got $w"
g=$($PSQL -c "SELECT count(*) FROM objects WHERE storage_class='GLACIER' AND key LIKE 'e2e-%'")
[ "$g" = 5 ] || fail "expected 5 GLACIER objects, got $g"
[ ! -e "$TAPEBERG_BUFFER/e2e-file1" ] || fail "disk copies should be dropped after archive"
echo "4 objects on TB0001L5 (EOM-retried), 1 on TB0002L5 — swap verified"

say "verify: tape-durability handoff report"
"$BIN" verify tapeberg e2e-file1 --json > "$WORK/verify-safe.json" \
  || fail "verify must accept a GLACIER object with a tape placement"
python3 -c '
import json, sys
d = json.load(open(sys.argv[1]))
assert d["objects"] == 1 and d["safe"] == 1 and d["unsafe"] == 0 and d["durable"] is True, d
e = d["entries"][0]
assert e["state"] == "safe" and e["storage_class"] == "GLACIER", e
assert e["parts_required"] == 1 and e["parts_placed"] >= 1, e
' "$WORK/verify-safe.json" || fail "verify safe JSON does not describe a tape-resident object"
"$BIN" verify tapeberg e2e-file1 > "$WORK/verify-safe.txt" \
  || fail "verify human report must exit 0 for a durable object"
grep -q '1 safe' "$WORK/verify-safe.txt" || fail "verify human report missing the safe summary"
# A freshly ingested object is buffered, not durable: the command must
# report it and exit nonzero until a worker places it on tape.
"$BIN" ingest "$WORK/src1" e2e-verify-pending >/dev/null
if "$BIN" verify tapeberg e2e-verify-pending --json > "$WORK/verify-pending.json" 2> "$WORK/verify-pending.err"; then
  fail "verify must exit nonzero while an object is only buffered"
fi
python3 -c '
import json, sys
d = json.load(open(sys.argv[1]))
assert d["objects"] == 1 and d["safe"] == 0 and d["unsafe"] == 1, d
assert d["pending"] == 1 and d["durable"] is False, d
e = d["entries"][0]
assert e["state"] == "pending" and e["storage_class"] == "STANDARD", e
assert e["parts_required"] == 1 and e["parts_placed"] == 0, e
' "$WORK/verify-pending.json" || fail "verify pending JSON does not describe a buffered object"
"$BIN" rm e2e-verify-pending >/dev/null
$PSQL -c "DELETE FROM archive_requests WHERE object_id IN (SELECT id FROM objects WHERE key='e2e-verify-pending');
DELETE FROM objects WHERE key='e2e-verify-pending';" >/dev/null
echo "verify: GLACIER+placement is durable; a fresh STANDARD object is pending and gates source deletion"

say "worker pass 2: restore from tape 1 (fsf seek) and tape 2"
"$BIN" restore e2e-file1 3
"$BIN" restore e2e-file4 3   # archive_id 4: exercises mt fsf positioning
"$BIN" restore e2e-file5 3   # lives on TB0002L5
"$BIN" worker

for i in 1 4 5; do
  s=$($PSQL -c "SELECT state FROM retrieve_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-file$i'")
  [ "$s" = restored ] || fail "e2e-file$i restore state=$s"
  "$BIN" get e2e-file$i > "$WORK/out$i"
  cmp "$WORK/src$i" "$WORK/out$i" || fail "e2e-file$i differs from source bytes"
done
echo "3 restores byte-identical to sources"

say "restore pool follows tape placement, not the caller's TAPEBERG_POOL"
# A pool name no worker serves anywhere: even if this regresses, the
# request can never reach a real rig's worker (which would ask a human
# to load a virtual tape into a physical drive — the 0004/0005 incident).
MIS=e2e-misroute
TAPEBERG_POOL=$MIS "$BIN" restore e2e-file3 1
rp=$($PSQL -c "SELECT r.pool FROM retrieve_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-file3' AND r.state='pending'")
[ "$rp" = vtl ] || fail "restore with TAPEBERG_POOL=$MIS queued in pool '$rp', want vtl (where e2e-file3's tape is)"
"$BIN" worker
s=$($PSQL -c "SELECT r.state FROM retrieve_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-file3' ORDER BY r.id DESC LIMIT 1")
[ "$s" = restored ] || fail "placement-routed restore of e2e-file3 state=$s"
"$BIN" get e2e-file3 > "$WORK/out3"
cmp "$WORK/src3" "$WORK/out3" || fail "e2e-file3 differs from source bytes"
echo "restore queued by placement (vtl) despite TAPEBERG_POOL=$MIS; byte-identical"

say "worker re-routes a restore already queued in the wrong pool"
$PSQL -c "INSERT INTO retrieve_requests (object_id, pin_days, pool) SELECT id, 1, '$MIS' FROM objects WHERE key='e2e-file3'" >/dev/null
out=$(TAPEBERG_POOL=$MIS "$BIN" worker 2>&1)
echo "$out"
echo "$out" | grep "re-routed $MIS -> vtl" >/dev/null || fail "the $MIS worker did not re-route the misqueued restore"
rp=$($PSQL -c "SELECT r.pool FROM retrieve_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-file3' AND r.state='pending'")
[ "$rp" = vtl ] || fail "re-routed restore sits in pool '$rp', want vtl"
# Leave nothing pending for later passes.
$PSQL -c "UPDATE retrieve_requests SET state='cancelled' WHERE state='pending' AND object_id=(SELECT id FROM objects WHERE key='e2e-file3')" >/dev/null
echo "misqueued restore handed to the pool that holds its tape"

say "crash recovery: stale in-flight jobs are reaped at startup (issue #33)"
# A worker killed mid-job leaves rows in-flight forever: the archive
# stays 'assigned' (object never reaches tape), the restore 'restoring'
# (clients retry and get RestoreAlreadyInProgress for eternity).
# Startup — holding the exclusive buffer lock — reaps stale in-flight
# rows back to pending, and the same pass redoes them. Both fixtures
# get assigned_at/updated_at 2-3h in the past, like a worker that died
# before noon. (This section must not touch e2e-file1/2/3/4/5: the
# manual-changer section below drives them.)
dd if=/dev/urandom of="$WORK/src6" bs=1M count=5 status=none
"$BIN" ingest "$WORK/src6" e2e-file6 >/dev/null
$PSQL -q -c "UPDATE archive_requests SET state='assigned', tape_id=NULL, assigned_at=now() - interval '2 hours', updated_at=now() - interval '3 hours' WHERE object_id=(SELECT id FROM objects WHERE key='e2e-file6')" \
  || fail "stale-archive fixture failed"
out=$("$BIN" worker 2>&1)
echo "$out"
echo "$out" | grep -q "recovered 1 stale archive" || fail "worker did not reap the stale archive job"
wa=$($PSQL -c "SELECT r.state FROM archive_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-file6'")
[ "$wa" = written ] || fail "reaped stale archive was not written, state=$wa"
[ "$($PSQL -c "SELECT storage_class FROM objects WHERE key='e2e-file6'")" = GLACIER ] || fail "recovered archive should be GLACIER on tape"
# Now the same drill for a restore: e2e-file6 is on tape.
"$BIN" restore e2e-file6 3   # pin 3 days: survives the expiry sweep below
$PSQL -q -c "UPDATE retrieve_requests SET state='restoring', assigned_at=now() - interval '2 hours', updated_at=now() - interval '3 hours' WHERE object_id=(SELECT id FROM objects WHERE key='e2e-file6')" \
  || fail "stale-restore fixture failed"
out=$("$BIN" worker 2>&1)
echo "$out"
echo "$out" | grep -q "1 stale restore" || fail "worker did not reap the stale restore job"
s=$($PSQL -c "SELECT r.state FROM retrieve_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-file6' ORDER BY r.id DESC LIMIT 1")
[ "$s" = restored ] || fail "reaped stale restore was not redone, state=$s"
"$BIN" get e2e-file6 > "$WORK/out6recovered"
cmp "$WORK/src6" "$WORK/out6recovered" || fail "recovered restore reads wrong bytes"
echo "stale archive and stale restore both reaped and redone in one pass; bytes verified"

say "worker pass 3: pin expiry sweep"
$PSQL -c "UPDATE retrieve_requests SET expires_at = now() - interval '1 hour' WHERE object_id=(SELECT id FROM objects WHERE key='e2e-file1')" >/dev/null
"$BIN" worker
s=$($PSQL -c "SELECT storage_class FROM objects WHERE key='e2e-file1'")
[ "$s" = GLACIER ] || fail "e2e-file1 should return to GLACIER after pin expiry, got $s"
[ ! -e "$TAPEBERG_BUFFER/e2e-file1" ] || fail "expired disk copy should be removed"
rs=$($PSQL -c "SELECT state FROM retrieve_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-file1'")
[ "$rs" = expired ] || fail "request state expected 'expired', got '$rs'"
echo "pin expired: file unpinned, object back to GLACIER"

say "manual-changer mode: scripted human plays the robot arm"
export TAPEBERG_CHANGER=manual
export TAPEBERG_ACK_DIR="$WORK/ack"
mkdir -p "$TAPEBERG_ACK_DIR"
"$BIN" restore e2e-file2 2

"$BIN" worker &
WPID=$!
for _ in $(seq 1 60); do
  [ -e "$TAPEBERG_ACK_DIR/prompt" ] && break
  sleep 1
done
[ -e "$TAPEBERG_ACK_DIR/prompt" ] || { kill $WPID 2>/dev/null || true; fail "no manual prompt appeared"; }
ACTION=$(awk -F': ' '/^ACTION/{print $2}' "$TAPEBERG_ACK_DIR/prompt")
TAPE=$(awk -F': ' '/^TAPE/{print $2}' "$TAPEBERG_ACK_DIR/prompt")
echo "prompt received: $ACTION $TAPE — human (script) acting"
if [ "$ACTION" = "load" ]; then
  slot=$(mtx -f "$CHANGER_DEV" status | grep "VolumeTag=$TAPE" | sed 's/.*Storage Element \([0-9]*\):Full.*/\1/')
  mtx -f "$CHANGER_DEV" load "$slot"
  "$BIN" ack "$TAPE"
fi
# Manual mode no longer prompts to unload — tapes stay in the drive
# between jobs. The worker should finish the restore and exit cleanly;
# a stale unload prompt would mean a regression.
wait $WPID || fail "manual-mode worker failed"
[ ! -e "$TAPEBERG_ACK_DIR/prompt" ] || fail "manual mode unexpectedly prompted to unload (tapes should stay put)"
"$BIN" get e2e-file2 > "$WORK/out2"
cmp "$WORK/src2" "$WORK/out2" || fail "e2e-file2 differs from source bytes"
echo "manual-changer restore verified (prompt -> ack -> restore byte-identical)"
unset TAPEBERG_CHANGER TAPEBERG_ACK_DIR

say "tapeberg status"
TAPEBERG_CHANGER=robot "$BIN" status | tee "$WORK/status-out" >/dev/null
grep -Eq '^buffer: [0-9.]+/[0-9.]+ GiB \([0-9]+% used, upload ceiling [0-9]+%\)' "$WORK/status-out" \
  || fail "status should report buffer usage with the upload ceiling (issue #66): $(cat "$WORK/status-out" | tail -3)"
# Every tape-fill line names its pool (issue #116): pools decide which
# worker may load a tape, and same-purpose barcodes exist in two pools.
grep -E '^  [A-Z0-9]+ +(default|vtl) +' "$WORK/status-out" >/dev/null \
  || fail "status tape fill should show each tape's pool (issue #116): $(grep -A3 'tape fill' "$WORK/status-out")"
grep -E '^  [A-Z0-9]+ +vtl ' "$WORK/status-out" >/dev/null \
  || fail "status tape fill should name the vtl pool for this rig's tapes (issue #116)"
# Per-pool aggregate line (issue #117): written/capacity, live/dead, free.
grep -E '^pools:$' "$WORK/status-out" >/dev/null \
  || fail "status should have a pools section (issue #117): $(cat "$WORK/status-out")"
grep -E '^  vtl +[0-9]+ tape\(s\) +[0-9.]+ [kMGT]?B written / [0-9.]+ [kMGT]?B capacity +[0-9.]+ [kMGT]?B live +[0-9.]+ [kMGT]?B dead( \([0-9]+%\))? +[0-9.]+ [kMGT]?B free$' "$WORK/status-out" >/dev/null \
  || fail "pools section should show per-pool written/capacity/live/dead/free (issue #117): $(sed -n '/^pools:/,+3p' "$WORK/status-out")"
# A tape that has written bytes and lost some to deletes reports dead %.
DEADLINES=$(grep -cE '^  [A-Z0-9]+ +(default|vtl) .* bytes, [0-9]+ files(, [0-9]+% dead)?$' "$WORK/status-out")
[ "$DEADLINES" -gt 0 ] || fail "tape fill lines malformed (issue #117): $(sed -n '/^tape fill:/,+3p' "$WORK/status-out")"
echo "status: tape fill lines carry the owning pool; per-pool capacity lines aggregate written/live/dead/free"

say "rm: soft delete from the CLI"
head -c 1048576 /dev/urandom > "$WORK/rm-test"
"$BIN" ingest "$WORK/rm-test" e2e-rm-test >/dev/null || fail "ingest e2e-rm-test failed"
"$BIN" rm e2e-rm-test >/dev/null || fail "rm failed"
if "$BIN" get e2e-rm-test >/dev/null 2>"$WORK/rmerr" 2>&1; then
  fail "get on a deleted key must fail"
fi
[ "$($PSQL -c "SELECT count(*) FROM archive_requests WHERE state='pending' AND object_id IN (SELECT id FROM objects WHERE key='e2e-rm-test')")" = 0 ] || fail "rm must cancel pending archive requests"

say "pool + bucket admin CLI"
# refuses() runs a command that must FAIL; its stderr is shown for the log.
refuses() { if "$@" 2>"$WORK/refusal"; then fail "should have been refused: $*"; fi; echo "  refused: $(cat "$WORK/refusal")"; }
poolrow() { "$BIN" pool ls | awk -F'\t' -v p="$1" '$1==p'; }
bucketrow() { "$BIN" bucket ls | awk -F'\t' -v b="$1" '$1==b'; }

"$BIN" pool add e2e-pool --description "e2e scratch pool" >/dev/null || fail "pool add failed"
poolrow e2e-pool | grep '0 tape(s).*0 bucket(s).*single copy' >/dev/null || fail "pool ls row for e2e-pool: '$(poolrow e2e-pool)'"
refuses "$BIN" pool add e2e-pool
refuses "$BIN" pool add Bad_Name
refuses "$BIN" pool set e2e-nonexistent --no-ec      # used to report success
refuses "$BIN" bucket create e2e-bkt --pool e2e-nonexistent
refuses "$BIN" bucket create e2e-bkt                 # --pool is mandatory
refuses "$BIN" bucket create E2E_BAD --pool e2e-pool
"$BIN" bucket create e2e-bkt --pool e2e-pool >/dev/null || fail "bucket create failed"
[ "$($PSQL -c "SELECT pool FROM buckets WHERE name='e2e-bkt'")" = e2e-pool ] || fail "e2e-bkt not bound to e2e-pool"
refuses "$BIN" bucket create e2e-bkt --pool e2e-pool
poolrow e2e-pool | grep '1 bucket(s)' >/dev/null || fail "pool ls should count e2e-bkt: '$(poolrow e2e-pool)'"
refuses "$BIN" pool rm e2e-pool                      # a bucket is bound to it
refuses "$BIN" pool rm vtl                           # it has tapes
refuses "$BIN" pool rm default
refuses "$BIN" bucket set-pool e2e-bkt e2e-nonexistent
"$BIN" bucket set-pool e2e-bkt vtl >/dev/null || fail "bucket set-pool failed"
bucketrow e2e-bkt | grep 'pool vtl' >/dev/null || fail "bucket ls after set-pool: '$(bucketrow e2e-bkt)'"
"$BIN" pool rm e2e-pool >/dev/null || fail "pool rm of the now-unused pool failed"
[ "$($PSQL -c "SELECT count(*) FROM tape_pools WHERE name='e2e-pool'")" = 0 ] || fail "e2e-pool still exists"
# A bucket bound to a pool name that doesn't exist (free-text column) is flagged.
$PSQL -c "UPDATE buckets SET pool='e2e-ghost' WHERE name='e2e-bkt'" >/dev/null
bucketrow e2e-bkt | grep 'NO SUCH POOL' >/dev/null || fail "dangling pool binding not flagged: '$(bucketrow e2e-bkt)'"
$PSQL -c "UPDATE buckets SET pool='vtl' WHERE name='e2e-bkt'" >/dev/null
# bucket rm refuses live objects AND tombstones (rows are kept forever).
$PSQL -c "INSERT INTO objects (bucket_id, key, size_bytes) SELECT id, 'e2e-bkt-obj', 1 FROM buckets WHERE name='e2e-bkt'" >/dev/null
refuses "$BIN" bucket rm e2e-bkt
$PSQL -c "UPDATE objects SET deleted_at = now() WHERE key='e2e-bkt-obj'" >/dev/null
refuses "$BIN" bucket rm e2e-bkt
$PSQL -c "DELETE FROM objects WHERE key='e2e-bkt-obj'" >/dev/null
refuses "$BIN" bucket rm tapeberg                    # the CLI ingest bucket
"$BIN" bucket rm e2e-bkt >/dev/null || fail "bucket rm of an empty bucket failed"
[ "$($PSQL -c "SELECT count(*) FROM buckets WHERE name='e2e-bkt'")" = 0 ] || fail "e2e-bkt still exists"
"$BIN" pool ls
"$BIN" bucket ls
echo "pool/bucket admin: create, bind, rebind, refuse-when-in-use, remove"

say "tape admin CLI"
taperow() { "$BIN" tape ls | awk -F'\t' -v t="$1" '$1==t'; }
tapeid() { $PSQL -c "SELECT id FROM tapes WHERE barcode='$1'"; }
# A vtl tape holding live data by now, and an empty active one.
LIVE=$($PSQL -c "SELECT t.barcode FROM tapes t JOIN tape_files tf ON tf.tape_id=t.id JOIN objects o ON o.id=tf.object_id AND o.deleted_at IS NULL ORDER BY t.barcode LIMIT 1")
EMPTY=$($PSQL -c "SELECT barcode FROM tapes t WHERE state='active' AND NOT is_cleaning AND barcode <> '$LIVE' AND NOT EXISTS (SELECT 1 FROM tape_files tf WHERE tf.tape_id=t.id) ORDER BY barcode DESC LIMIT 1")
[ -n "$LIVE" ] && [ -n "$EMPTY" ] || fail "fixture: need a live and an empty vtl tape (live='$LIVE' empty='$EMPTY')"
echo "  live tape $LIVE, empty tape $EMPTY"

[ "$("$BIN" tape ls --pool vtl | wc -l)" = 17 ] || fail "tape ls --pool vtl should list the 17 seeded tapes"
taperow "$LIVE" | grep 'pool vtl' | grep -v '\b0 live file' >/dev/null || fail "tape ls row for $LIVE: '$(taperow "$LIVE")'"

refuses "$BIN" tape add E2E901L5 100GB --pool e2e-tp            # no such pool
"$BIN" pool add e2e-tp >/dev/null
out=$("$BIN" tape add E2E901L5 100GB --pool e2e-tp) || fail "tape add --pool failed"
echo "$out" | grep 'pool e2e-tp' >/dev/null || fail "tape add must report the pool it used: $out"
[ "$($PSQL -c "SELECT p.name FROM tapes t JOIN tape_pools p ON p.id=t.pool_id WHERE barcode='E2E901L5'")" = e2e-tp ] || fail "E2E901L5 not in e2e-tp"
refuses "$BIN" tape add E2E901L5 --pool e2e-tp

# set-state: active <-> full; retire only when empty; retired comes back via reuse.
"$BIN" tape set-state E2E901L5 full >/dev/null && "$BIN" tape set-state E2E901L5 active >/dev/null || fail "active<->full"
refuses "$BIN" tape set-state E2E901L5 active                     # already
refuses "$BIN" tape set-state E2E901L5 lost                       # not offered
refuses "$BIN" tape set-state "$LIVE" retired                     # live data
"$BIN" tape set-state E2E901L5 retired >/dev/null || fail "retire an empty tape"
refuses "$BIN" tape set-state E2E901L5 active                     # retired: use reuse
refuses "$BIN" tape add E2E901L5 --pool e2e-tp                    # message points at reuse
grep 'tape reuse' "$WORK/refusal" >/dev/null || fail "re-adding a retired tape should point at 'tape reuse'"

# reuse: retired + fully dead only; drops the dead placement rows.
refuses "$BIN" tape reuse "$EMPTY"                                # not retired
$PSQL -c "INSERT INTO objects (bucket_id, key, size_bytes, deleted_at) SELECT id, 'e2e-tombstone', 7, now() FROM buckets WHERE name='tapeberg'" >/dev/null
$PSQL -c "INSERT INTO tape_files (tape_id, object_id, archive_id, physical_file, size_bytes) SELECT $(tapeid E2E901L5), id, 1, 1, 7 FROM objects WHERE key='e2e-tombstone'" >/dev/null
$PSQL -c "UPDATE tapes SET written_bytes=7 WHERE barcode='E2E901L5'" >/dev/null
out=$("$BIN" tape reuse E2E901L5) || fail "tape reuse failed"
echo "$out" | grep '1 stale placement' >/dev/null || fail "reuse should drop the tombstone's placement: $out"
[ "$($PSQL -c "SELECT state||':'||written_bytes FROM tapes WHERE barcode='E2E901L5'")" = active:0 ] || fail "reused tape should be active and empty"
[ "$($PSQL -c "SELECT count(*) FROM tape_files WHERE tape_id=$(tapeid E2E901L5)")" = 0 ] || fail "reuse left placement rows"
$PSQL -c "UPDATE tapes SET state='retired' WHERE barcode='$LIVE'" >/dev/null   # fabricate: retired yet live
refuses "$BIN" tape reuse "$LIVE"
$PSQL -c "UPDATE tapes SET state='active' WHERE barcode='$LIVE'" >/dev/null

# rm: unregister a tape entirely (issue #115). Refuses live data, in-flight
# work and non-retired tapes; --force covers only never-written tapes; dead
# placement rows drop with a count; history rows survive, detached.
refuses "$BIN" tape rm "$LIVE"                       # live data
refuses "$BIN" tape rm NOSUCH01
"$BIN" tape add E2E902L5 100GB --pool e2e-tp >/dev/null
refuses "$BIN" tape rm E2E902L5                      # active: retire first, or --force
out=$("$BIN" tape rm --force E2E902L5) || fail "tape rm --force of a never-written tape failed"
[ "$($PSQL -c "SELECT count(*) FROM tapes WHERE barcode='E2E902L5'")" = 0 ] || fail "tape rm left the row"
"$BIN" tape add E2E902L5 100GB --pool e2e-tp >/dev/null
$PSQL -c "UPDATE tapes SET written_bytes=5 WHERE barcode='E2E902L5'" >/dev/null
refuses "$BIN" tape rm --force E2E902L5              # --force is for never-written tapes only
$PSQL -c "INSERT INTO archive_requests (object_id, state, tape_id, pool) SELECT id, 'assigned', $(tapeid E2E902L5), 'vtl' FROM objects WHERE key='e2e-tombstone'" >/dev/null
refuses "$BIN" tape rm --force E2E902L5              # work in flight
$PSQL -c "DELETE FROM archive_requests WHERE tape_id=$(tapeid E2E902L5) AND state='assigned'" >/dev/null
refuses "$BIN" tape rm E2E902L5                      # not retired: retire or --force
grep -e 'retire' -e 'force' "$WORK/refusal" >/dev/null || fail "rm refusal should point at retire/--force: $(cat "$WORK/refusal")"
"$BIN" tape set-state E2E902L5 retired >/dev/null
"$BIN" tape rm E2E902L5 >/dev/null || fail "tape rm of a retired empty tape failed"
[ "$($PSQL -c "SELECT count(*) FROM tapes WHERE barcode='E2E902L5'")" = 0 ] || fail "tape rm left the row"
"$BIN" tape add E2E903L5 100GB --pool e2e-tp >/dev/null
$PSQL -c "INSERT INTO objects (bucket_id, key, size_bytes, deleted_at) SELECT id, 'e2e-rm-tombstone', 7, now() FROM buckets WHERE name='tapeberg'" >/dev/null
$PSQL -c "INSERT INTO tape_files (tape_id, object_id, archive_id, physical_file, size_bytes) SELECT $(tapeid E2E903L5), id, 1, 1, 7 FROM objects WHERE key='e2e-rm-tombstone'" >/dev/null
$PSQL -c "INSERT INTO archive_requests (object_id, state, tape_id, pool) SELECT id, 'written', $(tapeid E2E903L5), 'vtl' FROM objects WHERE key='e2e-rm-tombstone'" >/dev/null
$PSQL -c "UPDATE tapes SET written_bytes=7, state='retired' WHERE barcode='E2E903L5'" >/dev/null
out=$("$BIN" tape rm E2E903L5) || fail "tape rm with dead placements failed"
echo "$out" | grep '1 dead placement' >/dev/null || fail "rm should count dropped dead placements: $out"
[ "$($PSQL -c "SELECT count(*) FROM tape_files tf JOIN objects o ON o.id=tf.object_id WHERE o.key='e2e-rm-tombstone'")" = 0 ] || fail "rm left placement rows"
[ "$($PSQL -c "SELECT count(*) FROM tapes WHERE barcode='E2E903L5'")" = 0 ] || fail "tape rm left the row"
[ "$($PSQL -c "SELECT count(*) FROM archive_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-rm-tombstone'")" = 1 ] \
  || fail "rm should keep the historical archive request row"
[ "$($PSQL -tAc "SELECT count(*) FROM archive_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-rm-tombstone' AND r.tape_id IS NULL")" = 1 ] \
  || fail "rm should detach the historical archive request from the tape"
$PSQL -c "DELETE FROM archive_requests WHERE object_id IN (SELECT id FROM objects WHERE key='e2e-rm-tombstone');
DELETE FROM objects WHERE key='e2e-rm-tombstone'" >/dev/null

# mv: never splits an object across pools; moves sets atomically; refuses in-flight tapes.
OBJ=$($PSQL -c "SELECT tf.object_id FROM tape_files tf JOIN objects o ON o.id=tf.object_id AND o.deleted_at IS NULL WHERE tf.tape_id=$(tapeid "$LIVE") LIMIT 1")
$PSQL -c "INSERT INTO tape_files (tape_id, object_id, part_number, archive_id, physical_file, size_bytes) VALUES ($(tapeid "$EMPTY"), $OBJ, 99, 1, 1, 1)" >/dev/null
refuses "$BIN" tape mv "$LIVE" --to e2e-tp                        # its object also lives on $EMPTY
grep 'split objects across pools' "$WORK/refusal" >/dev/null || fail "mv should explain the split"
[ "$($PSQL -c "SELECT p.name FROM tapes t JOIN tape_pools p ON p.id=t.pool_id WHERE barcode='$LIVE'")" = vtl ] || fail "refused mv must not move anything"
"$BIN" tape mv "$LIVE" "$EMPTY" --to e2e-tp >/dev/null || fail "moving the whole set should work"
[ "$($PSQL -c "SELECT count(*) FROM tapes t JOIN tape_pools p ON p.id=t.pool_id WHERE p.name='e2e-tp' AND barcode IN ('$LIVE','$EMPTY')")" = 2 ] || fail "set not moved"
"$BIN" tape mv "$LIVE" "$EMPTY" --to vtl >/dev/null || fail "move the set back"
$PSQL -c "DELETE FROM tape_files WHERE object_id=$OBJ AND part_number=99" >/dev/null
$PSQL -c "INSERT INTO archive_requests (object_id, state, tape_id, pool) VALUES ($OBJ, 'assigned', $(tapeid "$EMPTY"), 'vtl')" >/dev/null
refuses "$BIN" tape mv "$EMPTY" --to e2e-tp                       # an archive is being written to it
refuses "$BIN" tape set-state "$EMPTY" full
$PSQL -c "DELETE FROM archive_requests WHERE tape_id=$(tapeid "$EMPTY") AND state='assigned'" >/dev/null
refuses "$BIN" tape mv "$EMPTY" --to vtl                          # already there
refuses "$BIN" tape mv NOSUCH01 --to vtl

# Leave the catalog as the test found it.
$PSQL -c "DELETE FROM tapes WHERE barcode='E2E901L5'" >/dev/null
"$BIN" pool rm e2e-tp >/dev/null || fail "e2e-tp should be removable once empty"
"$BIN" tape ls --pool vtl
echo "tape admin: ls, add --pool, set-state, reuse, mv (atomic sets, no pool splits, no in-flight moves)"

say "--bucket: ingest/get/restore/rm in another bucket"
"$BIN" bucket create e2e-alt --pool vtl >/dev/null || fail "bucket create e2e-alt"
refuses "$BIN" ingest "$WORK/src1" e2e-x --bucket e2e-nope
printf 'alt-bytes' > "$WORK/alt"
out=$("$BIN" ingest "$WORK/alt" e2e-file1 --bucket e2e-alt) || fail "ingest --bucket e2e-alt failed"
echo "$out" | grep 'into bucket e2e-alt.*queued for pool vtl' >/dev/null || fail "ingest --bucket output: $out"
# Same key in two buckets: independent objects, independent staged bytes.
[ "$("$BIN" get e2e-file1 --bucket e2e-alt)" = alt-bytes ] || fail "get --bucket e2e-alt e2e-file1 returned the wrong bytes"
[ "$($PSQL -c "SELECT count(*) FROM objects WHERE key='e2e-file1' AND deleted_at IS NULL")" = 2 ] || fail "e2e-file1 should exist in both buckets"
# An explicit --bucket follows the bucket's pool, whatever TAPEBERG_POOL says.
TAPEBERG_POOL=e2e-misroute "$BIN" ingest "$WORK/alt" e2e-alt2 --bucket e2e-alt >/dev/null || fail "ingest --bucket with a different TAPEBERG_POOL"
[ "$($PSQL -c "SELECT r.pool FROM archive_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-alt2' AND r.state='pending'")" = vtl ] \
  || fail "ingest --bucket e2e-alt should queue for the bucket's pool (vtl)"
# restore/get hints carry the bucket.
$PSQL -c "UPDATE objects SET storage_class='GLACIER', disk_path=NULL WHERE key='e2e-alt2'" >/dev/null   # fabricate: archived
refuses "$BIN" get e2e-alt2 --bucket e2e-alt
grep -- "restore e2e-alt2 --bucket e2e-alt" "$WORK/refusal" >/dev/null || fail "get hint should include --bucket: $(cat "$WORK/refusal")"
refuses "$BIN" get e2e-alt2                                        # not in the default bucket
# rm hits only the named bucket.
"$BIN" rm e2e-file1 --bucket e2e-alt >/dev/null || fail "rm --bucket"
[ "$($PSQL -c "SELECT b.name FROM objects o JOIN buckets b ON b.id=o.bucket_id WHERE o.key='e2e-file1' AND o.deleted_at IS NULL")" = tapeberg ] \
  || fail "rm --bucket e2e-alt must leave tapeberg/e2e-file1 alone"
"$BIN" rm e2e-alt2 --bucket e2e-alt >/dev/null || fail "rm e2e-alt2"
echo "--bucket: per-bucket keys, bucket's pool decides, hints and rm scoped to the bucket"

say "pickTape skips 'full enough' tapes unless nothing else fits (issue #58)"
# Snapshot then surgically rewrite written_bytes; restore at the end so
# later expectations (and any rerun) see original values.
$PSQL -c "CREATE TABLE ff_floor_backup AS SELECT barcode, written_bytes, state, is_cleaning FROM tapes" >/dev/null || fail "ff: backup table"
# TB0001L5: 2MB free on a ~96MiB cart => below the 5% floor => "full enough".
$PSQL -c "UPDATE tapes SET state='active', is_cleaning=false, written_bytes = capacity_bytes - 2097152 WHERE barcode='TB0001L5'" >/dev/null
# TB0002L5: comfortably floor-eligible (and nearly empty).
$PSQL -c "UPDATE tapes SET state='active', is_cleaning=false, written_bytes = 1048576 WHERE barcode='TB0002L5'" >/dev/null
printf 'floor-a-bytes' > "$WORK/floora"
head -c 1048576 /dev/urandom > "$WORK/floorb"
"$BIN" ingest "$WORK/floora" e2e-floor1 >/dev/null || fail "ff: ingest e2e-floor1"
"$BIN" worker >/dev/null || fail "ff: worker pass for e2e-floor1"
FT=$($PSQL -c "SELECT t.barcode FROM archive_requests r JOIN tapes t ON t.id=r.tape_id JOIN objects o ON o.id=r.object_id WHERE o.key='e2e-floor1' ORDER BY r.id DESC LIMIT 1")
[ -n "$FT" ] || fail "ff: e2e-floor1 never landed on a tape"
[ "$FT" != "TB0001L5" ] || fail "ff: e2e-floor1 was written to the 'full enough' tape TB0001L5 — the floor did not exclude it"
echo "floor: e2e-floor1 went to $FT, skipping full-enough TB0001L5"
# Fallback leg: leave EVERY active vtl tape 1MB free (below the floor)
# and queue a 1MB object — the floor must lift rather than stall, and
# the least-written fit gets the job (pool still drains).
$PSQL -c "UPDATE tapes SET written_bytes = capacity_bytes - 1048576 WHERE pool_id=(SELECT id FROM tape_pools WHERE name='vtl') AND state='active'" >/dev/null
"$BIN" ingest "$WORK/floorb" e2e-floor2 >/dev/null || fail "ff: ingest e2e-floor2"
"$BIN" worker >/dev/null || fail "ff: worker pass for e2e-floor2"
FST=$($PSQL -c "SELECT r.state || ':' || COALESCE(t.barcode,'NULL') FROM archive_requests r JOIN objects o ON o.id=r.object_id LEFT JOIN tapes t ON t.id=r.tape_id WHERE o.key='e2e-floor2' ORDER BY r.id DESC LIMIT 1")
case "$FST" in
  written:*) ;;
  *) fail "ff: floor fallback should still queue e2e-floor2 onto a tape (got '$FST')" ;;
esac
echo "floor fallback: e2e-floor2 landed on $FST with every tape below the floor"
$PSQL -c "UPDATE tapes t SET written_bytes = b.written_bytes, state = b.state, is_cleaning = b.is_cleaning FROM ff_floor_backup b WHERE b.barcode = t.barcode" >/dev/null
$PSQL -c "DROP TABLE ff_floor_backup" >/dev/null
rm -f "$WORK/floora" "$WORK/floorb"
echo "written_bytes snapshot restored"

say "logging: operational lines carry ISO timestamps + levels; TAPEBERG_LOG_LEVEL filters (issue #73)"
printf 'log-fixture' > "$WORK/logline"
"$BIN" ingest "$WORK/logline" log-e2e >/dev/null || fail "logging: ingest fixture"
L=$("$BIN" worker 2>&1)
echo "$L" | grep -q 'level=INFO' || fail "logging: worker operational lines must carry a level token (got: $L)"
echo "$L" | grep -qE 'time=[0-9]{4}-[0-9]{2}-[0-9]{2}T' || fail "logging: worker lines must carry an ISO-8601 timestamp (got: $L)"
if echo "$L" | grep -q '\\n"'; then fail "logging: a message ends with a literal \n — slog escapes trailing newlines (got: $L)"; fi
# warn level suppresses the info-class completion line but the work still happens
"$BIN" ingest "$WORK/logline" log-e2e-2 >/dev/null || fail "logging: ingest fixture 2"
W2=$(TAPEBERG_LOG_LEVEL=warn "$BIN" worker 2>&1)
if echo "$W2" | grep -q 'level=INFO'; then fail "logging: TAPEBERG_LOG_LEVEL=warn must suppress info lines (got: $W2)"; fi
[ "$($PSQL -tAc "SELECT storage_class FROM objects WHERE key='log-e2e-2' AND deleted_at IS NULL")" = GLACIER ] \
  || fail "logging: warn-level worker pass must still complete the archive (behavior changed, not just volume)"
echo "logging: leveled operation confirmed (info lines stamped, warn-level pass silent but effective)"

say "backup-catalog: catalog dump on tape + instructions proven by real import"
# The command waits for its object to reach tape; the worker pulls a
# queue item per pass, so drain in a loop until the background command
# exits — a single pass can start BEFORE the ingest lands and find an
# empty archive queue, which would leave the dump waiting forever.
# TAPEBERG_BACKUP_TIMEOUT_MIN is short here so any real failure names
# itself instead of riding the suite's timeout.
export TAPEBERG_BACKUP_TIMEOUT_MIN=2
"$BIN" backup-catalog >"$WORK/dr-doc.md" 2>"$WORK/dr.err" & DR_PID=$!
for _ in $(seq 1 90); do
  kill -0 $DR_PID 2>/dev/null || break
  "$BIN" worker >/dev/null 2>&1 || fail "backup-catalog: worker pass failed"
  sleep 1
done
wait $DR_PID || { cat "$WORK/dr-doc.md"; echo "stderr: $(cat "$WORK/dr.err")"; fail "backup-catalog failed"; }
grep -q 'TAPEBERG CATALOG DISASTER RECOVERY INSTRUCTIONS' "$WORK/dr-doc.md" \
  || fail "backup-catalog: recovery instructions not printed"
for pat in 'mt -f' 'dd if=' 'bs=262144' 'zcat' 'psql -d tapeberg' 'sha256sum' 'rewind' 'tar -b 512 -xvf'; do
  grep -q -- "$pat" "$WORK/dr-doc.md" || fail "backup-catalog: doc missing '$pat'"
done
DR_SHA=$(grep -oP 'plain dump:  sha256 == \K[0-9a-f]{64}' "$WORK/dr-doc.md")
DR_CSHA=$(grep -oP 'custom dump: sha256 == \K[0-9a-f]{64}' "$WORK/dr-doc.md")
TAR_SHA=$(grep -oP 'untarring\): sha256 == \K[0-9a-f]{64}' "$WORK/dr-doc.md")
DR_OBJ=$(grep -oP 'dump time: \K[0-9]+' "$WORK/dr-doc.md")
DR_PLACE=$(grep -oP 'live object rows, \K[0-9]+' "$WORK/dr-doc.md")
DR_KEY=$(grep -oP 'catalog-backup-[0-9TZ]+\.tar' "$WORK/dr-doc.md" | head -1)
[ -n "$DR_SHA" ] || fail "backup-catalog: doc does not state the plain dump's sha256"
[ -n "$DR_CSHA" ] || fail "backup-catalog: doc does not state the custom dump's sha256"
[ -n "$TAR_SHA" ] || fail "backup-catalog: doc does not state the whole tar's sha256"
[ -n "$DR_OBJ" ] && [ -n "$DR_PLACE" ] || fail "backup-catalog: doc does not state dump-time row counts"
[ -n "$DR_KEY" ] || fail "backup-catalog: doc does not name its key"
DR_PHYS=$($PSQL -tAc "SELECT tf.physical_file FROM tape_files tf JOIN objects o ON o.id=tf.object_id WHERE o.key='$DR_KEY' AND tf.part_number=1")
[ -n "$DR_PHYS" ] || fail "backup-catalog: no physical_file for $DR_KEY"
grep -q "physical tape file number $DR_PHYS" "$WORK/dr-doc.md" \
  || fail "backup-catalog: doc must state physical_file $DR_PHYS (not archive_id)"
if [ "$DR_PHYS" -gt 1 ]; then
  grep -Eq "mt -f [^ ]+ fsf $((DR_PHYS-1))(\$| )" "$WORK/dr-doc.md" \
    || fail "backup-catalog: doc must skip physical_file-1 = $((DR_PHYS-1))"
fi
# Prove the instructions end-to-end: bring the dump back through the
# normal placement path (restore → worker → get), then import into a
# THROWAWAY database exactly the way step 7 says, and compare the row
# counts the doc claims.
"$BIN" restore "$DR_KEY" --bucket '_catalog' >/dev/null || fail "backup-catalog: restore of the dump object failed"
# The dump came back to disk via a restore: drain until the placement
# is readable again (worker pass per retrieve), then read it.
for _ in $(seq 1 60); do
  CLS=$($PSQL -tAc "SELECT storage_class FROM objects WHERE key='$DR_KEY' AND disk_path IS NOT NULL AND deleted_at IS NULL")
  [ "$CLS" = "STANDARD" ] && break
  "$BIN" worker >/dev/null 2>&1
  sleep 1
done
"$BIN" get "$DR_KEY" --bucket '_catalog' > "$WORK/backup.tar" || fail "backup-catalog: read-back of the dump failed"
tar -tf "$WORK/backup.tar" | grep -q "${DR_KEY%.tar}.sql.gz" || fail "backup-catalog: retrieved tar misses the plain dump member"
tar -tf "$WORK/backup.tar" | grep -q "${DR_KEY%.tar}.dump" || fail "backup-catalog: retrieved tar misses the custom dump member"
tar -xf "$WORK/backup.tar" -C "$WORK"
[ "$(sha256sum "$WORK/backup.tar" | cut -d' ' -f1)" = "$TAR_SHA" ] || fail "backup-catalog: retrieved tar's sha256 differs from the doc's"
sha256sum -c <<< "$DR_SHA  $WORK/${DR_KEY%.tar}.sql.gz" >/dev/null || fail "backup-catalog: extracted plain dump's sha256 differs from the doc's"
sha256sum -c <<< "$DR_CSHA  $WORK/${DR_KEY%.tar}.dump" >/dev/null || fail "backup-catalog: extracted custom dump's sha256 differs from the doc's"
# The test rig's role lacks CREATEDB (a real rig would use the doc's
# fresh-database step exactly). Equivalent empty-namespace proof: import
# into a throwaway SCHEMA by rewriting the dump's source-schema
# qualification — the dump still must load through plain psql DDL alone.
DR_SCHEMA=dr_import_e2e
PGOPTIONS= $PSQL -c "DROP SCHEMA IF EXISTS $DR_SCHEMA CASCADE" >/dev/null || true
$PSQL -c "CREATE SCHEMA $DR_SCHEMA" >/dev/null 2>&1 || true
zcat "$WORK/${DR_KEY%.tar}.sql.gz" \
  | sed -E "s/${TAPEBERG_SCHEMA}\./${DR_SCHEMA}./g; s/SCHEMA ${TAPEBERG_SCHEMA}/SCHEMA ${DR_SCHEMA}/g" \
  | PGOPTIONS= psql "$TAPEBERG_DB_URL" -Xq >/dev/null \
  || fail "backup-catalog: the printed steps failed — zcat | psql could not rebuild the catalog"
V_OBJ=$(PGOPTIONS= psql "$TAPEBERG_DB_URL" -tAc "SELECT count(*) FROM $DR_SCHEMA.objects WHERE deleted_at IS NULL")
V_PLACE=$(PGOPTIONS= psql "$TAPEBERG_DB_URL" -tAc "SELECT count(*) FROM $DR_SCHEMA.tape_files")
[ "$V_OBJ" = "$DR_OBJ" ] || fail "backup-catalog: restored catalog has $V_OBJ object rows, doc claimed $DR_OBJ"
[ "$V_PLACE" = "$DR_PLACE" ] || fail "backup-catalog: restored catalog has $V_PLACE placement rows, doc claimed $DR_PLACE"
PGOPTIONS= $PSQL -c "DROP SCHEMA $DR_SCHEMA CASCADE" >/dev/null
echo "backup-catalog: dump round-tripped from tape, doc counts verified on import ($V_OBJ objects, $V_PLACE placements)"

say "cli help: first-class --help/-h/no-args, usage↔dispatch in sync (issue #74)"
"$BIN" --help > "$WORK/help.out" 2> "$WORK/help.err" \
  || { cat "$WORK/help.err"; fail "cli: --help must succeed (exit 0)"; }
[ -s "$WORK/help.out" ] && [ ! -s "$WORK/help.err" ] \
  || fail "cli: --help must print usage to stdout, not stderr"
grep -q 'backup-catalog' "$WORK/help.out" || fail "cli: usage does not document backup-catalog"
"$BIN" -h > /dev/null 2>&1 || fail "cli: -h must exit 0"
"$BIN" > /dev/null 2>&1 || fail "cli: no-args must behave as help (exit 0)"
"$BIN" no-such-command-xyz 2> "$WORK/bad.err" && fail "cli: unknown command must fail"
grep -q 'unknown command' "$WORK/bad.err" || fail "cli: unknown command must say so on stderr"
# Usage↔dispatch sync, statically (never EXECUTE the commands here —
# some have side effects). Every 'tapeberg X' usage line must have a
# dispatch case (or the pre-switch special case).
FAILC=""
for C in $(grep -oP '^  tapeberg \K\S+' "$WORK/help.out"); do
  if ! grep -qE "case \"$C\"|cmd == \"$C\"" "$ROOT/main.go"; then
    FAILC="$FAILC $C"
  fi
done
[ -z "$FAILC" ] || fail "cli: usage documents commands with no dispatch case:$FAILC"
echo "cli help: help flags exit 0 to stdout, usage↔dispatch in sync"

say "streaming tape writes: one session per tape, stable filemarks"
# A dedicated tape keeps the assertion deterministic. Blank it, retire the
# others, and write two batches in separate worker passes: one session per
# pass, no unload per file, and no extra filemark when a session closes.
export TAPEBERG_CHANGER=robot
slot=$(mtx -f "$CHANGER_DEV" status | grep 'VolumeTag=TB0001L5' | sed -n 's/.*Storage Element \([0-9]*\):Full.*/\1/p')
[ -n "$slot" ] || fail "streaming: TB0001L5 not found"
mtx -f "$CHANGER_DEV" unload >/dev/null 2>&1 || true
mtx -f "$CHANGER_DEV" load "$slot" >/dev/null
sleep 1
timeout 60 mt -f "$DRIVE" rewind || fail "streaming: rewind"
timeout 120 mt -f "$DRIVE" erase || fail "streaming: erase"
timeout 60 mt -f "$DRIVE" rewind || fail "streaming: rewind after erase"
mtx -f "$CHANGER_DEV" unload >/dev/null
$PSQL -c "DELETE FROM tape_files WHERE tape_id IN (SELECT id FROM tapes WHERE barcode='TB0001L5');
UPDATE tapes SET state='active', written_bytes=0, is_cleaning=false WHERE barcode='TB0001L5';
UPDATE tapes SET state='retired' WHERE barcode <> 'TB0001L5';
DELETE FROM objects WHERE key LIKE 'e2e-stream-%';" >/dev/null
"$BIN" bucket set-pool tapeberg vtl >/dev/null
REAL_MTX=$(command -v mtx)
mkdir -p "$WORK/bin"
cat > "$WORK/bin/mtx" <<'EOF'
#!/bin/sh
echo "$*" >> "$MTX_LOG"
exec "$REAL_MTX" "$@"
EOF
chmod +x "$WORK/bin/mtx"
export MTX_LOG="$WORK/mtx-stream.log" REAL_MTX
: > "$MTX_LOG"
for i in $(seq 1 6); do
  dd if=/dev/urandom of="$WORK/stream-src-$i" bs=4096 count=1 status=none
  "$BIN" ingest "$WORK/stream-src-$i" "e2e-stream-$i" --bucket tapeberg >/dev/null
done
PATH="$WORK/bin:$PATH" TAPEBERG_TAPE_FLUSH_FILES=2 TAPEBERG_TAPE_FLUSH_BYTES=32000000000 "$BIN" worker > "$WORK/stream-worker1.log" 2>&1 || fail "streaming: worker pass 1"
unl1=$(grep -c ' unload$' "$MTX_LOG" || true)
[ "$unl1" -le 1 ] || fail "streaming: same-tape batch unloaded $unl1 times"
grep -q 'wrote 6 file(s) in one tape session' "$WORK/stream-worker1.log" \
  || fail "streaming: six files did not share one tape session"
grep -q 'archive queue: 6 request(s)' "$WORK/stream-worker1.log" \
  || fail "streaming: archive queue depth was not logged"
grep -q 'wrote e2e-stream-1 at physical 1' "$WORK/stream-worker1.log" \
  || fail "streaming: per-file write progress was not logged"
grep -q 'flushing 2 file(s)' "$WORK/stream-worker1.log" \
  || fail "streaming: batch flush start was not logged"
grep -q 'flush complete' "$WORK/stream-worker1.log" \
  || fail "streaming: batch flush completion was not logged"
flushes1=$(grep -c 'flushed 2 file(s)' "$WORK/stream-worker1.log" || true)
[ "$flushes1" -eq 3 ] || fail "streaming: pass1 flush count = $flushes1, want 3"
phys1=$($PSQL -c "SELECT string_agg(physical_file::text, ',' ORDER BY physical_file) FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id WHERE t.barcode='TB0001L5'")
[ "$phys1" = "1,2,3,4,5,6" ] || fail "streaming: pass1 physical files = $phys1"
for i in 7 8; do
  dd if=/dev/urandom of="$WORK/stream-src-$i" bs=4096 count=1 status=none
  "$BIN" ingest "$WORK/stream-src-$i" "e2e-stream-$i" --bucket tapeberg >/dev/null
done
PATH="$WORK/bin:$PATH" TAPEBERG_TAPE_FLUSH_FILES=2 TAPEBERG_TAPE_FLUSH_BYTES=32000000000 "$BIN" worker > "$WORK/stream-worker2.log" 2>&1 || fail "streaming: worker pass 2"
phys2=$($PSQL -c "SELECT string_agg(physical_file::text, ',' ORDER BY physical_file) FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id WHERE t.barcode='TB0001L5'")
[ "$phys2" = "1,2,3,4,5,6,7,8" ] || fail "streaming: session close left a filemark gap: $phys2"
for i in $(seq 1 8); do "$BIN" restore "e2e-stream-$i" 1 --bucket tapeberg >/dev/null; done
"$BIN" worker > "$WORK/stream-restore.log" 2>&1 || fail "streaming: restore worker"
grep -q 'restoring e2e-stream-1 from tape TB0001L5' "$WORK/stream-restore.log" \
  || fail "streaming: restore progress was not logged"
for i in $(seq 1 8); do
  "$BIN" get "e2e-stream-$i" --bucket tapeberg > "$WORK/stream-out-$i"
  cmp "$WORK/stream-src-$i" "$WORK/stream-out-$i" || fail "streaming: e2e-stream-$i restore mismatch"
done
echo "streaming: 8 files written in two sessions, one unload per pass, contiguous filemarks, byte-identical restores"

say "logging: missing cache sources and failed cache cleanup are visible"
printf 'missing-cache' > "$WORK/missing-cache-src"
"$BIN" ingest "$WORK/missing-cache-src" e2e-missing-cache >/dev/null || fail "logging: ingest missing-cache fixture"
loc=$($PSQL -c "SELECT disk_path FROM objects WHERE key='e2e-missing-cache' AND deleted_at IS NULL")
[ -n "$loc" ] || fail "logging: missing-cache fixture has no cache locator"
rm -f "$loc"
req=$($PSQL -c "SELECT id FROM archive_requests WHERE object_id=(SELECT id FROM objects WHERE key='e2e-missing-cache') AND state='pending' ORDER BY id DESC LIMIT 1")
[ -n "$req" ] || fail "logging: missing-cache fixture has no pending request"
"$BIN" worker > "$WORK/missing-cache-worker.log" 2>&1 || fail "logging: worker pass with missing cache"
grep -q 'cache read e2e-missing-cache FAILED' "$WORK/missing-cache-worker.log" \
  || fail "logging: missing cache read was silent"
grep -q "archive request $req FAILED: open $loc: no such file or directory" "$WORK/missing-cache-worker.log" \
  || fail "logging: failed archive request was not logged"
state=$($PSQL -c "SELECT state FROM archive_requests WHERE id=$req")
[ "$state" = failed ] || fail "logging: missing cache request state = $state, want failed"
# A non-empty directory is a cache locator delete cannot remove; the
# failure must reach the log instead of disappearing.
mkdir -p "$WORK/cache-dir/child"
printf x > "$WORK/cache-dir/child/file"
"$BIN" ingest "$WORK/missing-cache-src" e2e-cleanup-fail >/dev/null || fail "logging: ingest cleanup fixture"
obj=$($PSQL -c "SELECT id FROM objects WHERE key='e2e-cleanup-fail' AND deleted_at IS NULL")
$PSQL -c "UPDATE objects SET disk_path='$WORK/cache-dir' WHERE id=$obj" >/dev/null
"$BIN" rm e2e-cleanup-fail > "$WORK/cleanup-rm.log" 2>&1 || fail "logging: rm cleanup fixture"
grep -q "cache: delete $WORK/cache-dir FAILED (rm e2e-cleanup-fail)" "$WORK/cleanup-rm.log" \
  || fail "logging: cache cleanup failure was silent"
echo "logging: missing cache and failed cache cleanup are visible"

printf '\nE2E PASS — all basic functions verified\n'
