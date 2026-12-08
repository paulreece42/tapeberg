#!/usr/bin/env bash
# Optional S3-cache end-to-end test against an external S3-compatible
# endpoint and the mhvtl dev rig. The local e2e suites cover the file
# backend; this proves the same paths with the bucket as the cache.
#
# Required env:
#   TAPEBERG_CACHE_S3_ENDPOINT  http(s)://host:port
#   TAPEBERG_CACHE_S3_BUCKET    existing bucket
#   TAPEBERG_CACHE_S3_KEY       access key
#   TAPEBERG_CACHE_S3_SECRET    secret key
# Optional:
#   TAPEBERG_CACHE_S3_REGION    default us-east-1
#   TAPEBERG_CACHE_S3_PREFIX    default unique per run
#   S3E2E_PORT                  Tapeberg endpoint port (default 7394)
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d /tmp/tapeberg-s3cache-e2e.XXXXXX)
PORT=${S3E2E_PORT:-7394}
S3L="127.0.0.1:$PORT"
PREFIX=${TAPEBERG_CACHE_S3_PREFIX:-s3-cache-e2e}
PREFIX="${PREFIX%/}-$$-$RANDOM"
export TAPEBERG_CACHE_S3_PREFIX="$PREFIX"
REGION=${TAPEBERG_CACHE_S3_REGION:-us-east-1}
BUCKET=$TAPEBERG_CACHE_S3_BUCKET
ENDPOINT=$TAPEBERG_CACHE_S3_ENDPOINT
SRV_PID=
cleanup() {
  rc=$?
  [ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null || true
  wait "$SRV_PID" 2>/dev/null || true
  rclone --config "$WORK/garage-rclone.conf" purge "cache:$BUCKET/${PREFIX%/}" >/dev/null 2>&1 || true
  rm -rf "$WORK"
  scratch_catalog_exit $rc
  exit $rc
}
trap cleanup EXIT
say() { printf '\n=== %s ===\n' "$*"; }
fail() { printf '\nS3 CACHE E2E FAIL: %s\n' "$*" >&2; exit 1; }
. "$ROOT/test/scratch-catalog.sh"

for v in TAPEBERG_CACHE_S3_ENDPOINT TAPEBERG_CACHE_S3_BUCKET TAPEBERG_CACHE_S3_KEY TAPEBERG_CACHE_S3_SECRET; do
  [ -n "${!v:-}" ] || { echo "$v is required" >&2; exit 1; }
done
command -v aws >/dev/null || fail "awscli not installed"
command -v rclone >/dev/null || fail "rclone not installed"

say "building tapeberg"
cd "$ROOT"
go build -o "$WORK/tapeberg" . || fail "build failed"
BIN="$WORK/tapeberg"

CHANGER_DEV=$(lsscsi -g | awk '$2=="mediumx"{print $NF}')
DRIVE=$(lsscsi -g | awk '$2=="tape" && $3=="IBM"{print $(NF-1); exit}' | sed 's:/st:/nst:')
[ -n "$DRIVE" ] || fail "no VTL tape drive found"

set -a; . "$ROOT/.env"; set +a
export TAPEBERG_CONF=/dev/null
export TAPEBERG_CACHE=s3
export TAPEBERG_CACHE_S3_PATH_STYLE=true
export TAPEBERG_CACHE_S3_REGION="$REGION"
export TAPEBERG_DRIVE="$DRIVE"
export TAPEBERG_DRIVES="$DRIVE"
export TAPEBERG_CHANGER=robot
export TAPEBERG_CHANGER_DEV="$CHANGER_DEV"
export TAPEBERG_POOL=vtl
export TAPEBERG_S3_KEY=tapeberg-test
export TAPEBERG_S3_SECRET=tapeberg-test-secret
export TAPEBERG_REPACK_THRESHOLD=0
export TAPEBERG_UPLOAD_TTL_DAYS=0
export TMPDIR="$WORK/tmp"
mkdir -p "$TMPDIR"
unset TAPEBERG_BUFFER

cat > "$WORK/garage-rclone.conf" <<CFG
[cache]
type = s3
provider = Other
access_key_id = $TAPEBERG_CACHE_S3_KEY
secret_access_key = $TAPEBERG_CACHE_S3_SECRET
endpoint = $ENDPOINT
region = $REGION
force_path_style = true
CFG
cache_ls() { rclone --config "$WORK/garage-rclone.conf" lsf -R "cache:$BUCKET/${PREFIX%/}/" 2>/dev/null || true; }
cache_has() { cache_ls | grep -Fx "$1" >/dev/null; }

scratch_catalog_up
PSQL="psql $TAPEBERG_DB_URL -tAq"

say "blanking four VTL tapes and splitting pools"
mtx -f "$CHANGER_DEV" unload >/dev/null 2>&1 || true
for bc in TB0001L5 TB0002L5 TB0003L5 TB0004L5; do
  slot=$(mtx -f "$CHANGER_DEV" status | grep "VolumeTag=$bc" | sed -n 's/.*Storage Element \([0-9]*\):Full.*/\1/p')
  [ -n "$slot" ] || fail "tape $bc not found"
  mtx -f "$CHANGER_DEV" load "$slot" >/dev/null
  sleep 1
  timeout 60 mt -f "$DRIVE" rewind || fail "rewind $bc"
  timeout 120 mt -f "$DRIVE" erase || fail "erase $bc"
  timeout 60 mt -f "$DRIVE" rewind || fail "rewind $bc after erase"
  mtx -f "$CHANGER_DEV" unload >/dev/null
done
"$BIN" pool add ec-test >/dev/null
"$BIN" pool set ec-test --ec-k 2 --ec-m 1 >/dev/null
$PSQL -c "UPDATE tapes SET state='retired' WHERE barcode NOT IN ('TB0001L5','TB0002L5','TB0003L5','TB0004L5');
UPDATE tapes SET state='active' WHERE barcode='TB0001L5';
UPDATE tapes SET state='active', pool_id=(SELECT id FROM tape_pools WHERE name='ec-test') WHERE barcode IN ('TB0002L5','TB0003L5','TB0004L5');" >/dev/null

say "starting Tapeberg S3 endpoint with cache=$TAPEBERG_CACHE"
if ss -ltn 2>/dev/null | grep -q ":$PORT "; then fail "port $PORT already in use"; fi
"$BIN" s3 "$S3L" > "$WORK/s3.log" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 40); do curl -sf -o /dev/null "http://$S3L/" && break; sleep 0.25; done
kill -0 "$SRV_PID" 2>/dev/null || { cat "$WORK/s3.log"; fail "s3 endpoint died"; }
export AWS_ACCESS_KEY_ID="$TAPEBERG_S3_KEY" AWS_SECRET_ACCESS_KEY="$TAPEBERG_S3_SECRET"
export AWS_CONFIG_FILE="$WORK/aws-config"
cat > "$AWS_CONFIG_FILE" <<'CFG'
[default]
s3 =
    multipart_threshold = 5MB
    multipart_chunksize = 5MB
CFG
AWS="aws --endpoint-url http://$S3L --region us-east-1"
$AWS s3api create-bucket --bucket cache-test >/dev/null || fail "create bucket"

say "PUT/HEAD/GET/range through Tapeberg; bytes land in Garage"
dd if=/dev/urandom of="$WORK/hello.bin" bs=1M count=1 status=none
$AWS s3 cp "$WORK/hello.bin" s3://cache-test/hello.bin >/dev/null || fail "put"
loc=$($PSQL -c "SELECT disk_path FROM objects WHERE bucket_id=(SELECT id FROM buckets WHERE name='cache-test') AND key='hello.bin' AND deleted_at IS NULL")
case "$loc" in "s3://$BUCKET/${PREFIX%/}/"*) ;; *) fail "disk_path is not an S3 locator: $loc";; esac
key=${loc#s3://$BUCKET/${PREFIX%/}/}
cache_has "$key" || fail "PUT did not land in Garage at $key"
$AWS s3 cp s3://cache-test/hello.bin "$WORK/hello.out" >/dev/null || fail "get"
cmp "$WORK/hello.bin" "$WORK/hello.out" || fail "GET bytes differ"
$AWS s3api get-object --bucket cache-test --key hello.bin --range bytes=100-199 "$WORK/range.out" >/dev/null || fail "range get"
dd if="$WORK/hello.bin" of="$WORK/range.expected" bs=1 skip=100 count=100 status=none
cmp "$WORK/range.expected" "$WORK/range.out" || fail "range bytes differ"

say "worker archives from the bucket; cache object is removed"
"$BIN" worker > "$WORK/worker-archive.log" 2>&1 || { cat "$WORK/worker-archive.log"; fail "worker archive"; }
sc=$($PSQL -c "SELECT storage_class FROM objects WHERE bucket_id=(SELECT id FROM buckets WHERE name='cache-test') AND key='hello.bin'")
[ "$sc" = GLACIER ] || fail "storage_class=$sc"
if cache_has "$key"; then fail "archived object still in Garage cache"; fi

say "restore materializes back into Garage; GET works"
$AWS s3api restore-object --bucket cache-test --key hello.bin --restore-request Days=1 >/dev/null || fail "restore request"
"$BIN" worker > "$WORK/worker-restore.log" 2>&1 || { cat "$WORK/worker-restore.log"; fail "worker restore"; }
loc=$($PSQL -c "SELECT disk_path FROM objects WHERE bucket_id=(SELECT id FROM buckets WHERE name='cache-test') AND key='hello.bin'")
case "$loc" in "s3://$BUCKET/${PREFIX%/}/"*) ;; *) fail "restored disk_path is not an S3 locator: $loc";; esac
key=${loc#s3://$BUCKET/${PREFIX%/}/}
cache_has "$key" || fail "restored object missing from Garage"
$AWS s3 cp s3://cache-test/hello.bin "$WORK/restored.out" >/dev/null || fail "get restored"
cmp "$WORK/hello.bin" "$WORK/restored.out" || fail "restored bytes differ"
$AWS s3api delete-object --bucket cache-test --key hello.bin >/dev/null || fail "delete"
loc=$($PSQL -c "SELECT COALESCE(disk_path,'') FROM objects WHERE bucket_id=(SELECT id FROM buckets WHERE name='cache-test') AND key='hello.bin'")
[ -z "$loc" ] || fail "deleted object still has disk_path=$loc"
if cache_has "$key"; then fail "deleted cache object still in Garage"; fi

say "multipart upload, merged GET, archive, restore"
dd if=/dev/urandom of="$WORK/mp.bin" bs=1M count=12 status=none
$AWS s3 cp "$WORK/mp.bin" s3://cache-test/mp.bin >/dev/null || fail "multipart put"
n=$($PSQL -c "SELECT count(*) FROM object_parts op JOIN objects o ON o.id=op.object_id JOIN buckets b ON b.id=o.bucket_id WHERE b.name='cache-test' AND o.key='mp.bin' AND op.disk_path IS NOT NULL")
[ "$n" -ge 2 ] || fail "expected multipart parts in cache, got $n"
$AWS s3 cp s3://cache-test/mp.bin "$WORK/mp.out" >/dev/null || fail "multipart get"
cmp "$WORK/mp.bin" "$WORK/mp.out" || fail "multipart bytes differ"
"$BIN" worker > "$WORK/worker-mp-archive.log" 2>&1 || { cat "$WORK/worker-mp-archive.log"; fail "worker multipart archive"; }
$AWS s3api restore-object --bucket cache-test --key mp.bin --restore-request Days=1 >/dev/null || fail "multipart restore request"
"$BIN" worker > "$WORK/worker-mp-restore.log" 2>&1 || { cat "$WORK/worker-mp-restore.log"; fail "worker multipart restore"; }
$AWS s3 cp s3://cache-test/mp.bin "$WORK/mp-restored.out" >/dev/null || fail "multipart restored get"
cmp "$WORK/mp.bin" "$WORK/mp-restored.out" || fail "multipart restored bytes differ"

say "CLI ingest/get use the same bucket cache"
"$BIN" ingest "$WORK/hello.bin" cli.bin --bucket cache-test >/dev/null || fail "cli ingest"
"$BIN" worker > "$WORK/worker-cli-archive.log" 2>&1 || { cat "$WORK/worker-cli-archive.log"; fail "worker cli archive"; }
"$BIN" restore cli.bin 1 --bucket cache-test >/dev/null || fail "cli restore request"
"$BIN" worker > "$WORK/worker-cli-restore.log" 2>&1 || { cat "$WORK/worker-cli-restore.log"; fail "worker cli restore"; }
"$BIN" get cli.bin --bucket cache-test > "$WORK/cli.out" || fail "cli get"
cmp "$WORK/hello.bin" "$WORK/cli.out" || fail "cli bytes differ"

say "EC 2+1 stripe source/restore through the bucket cache"
dd if=/dev/urandom of="$WORK/ec.bin" bs=1M count=2 status=none
"$BIN" bucket create ec-bucket --pool ec-test >/dev/null || fail "ec bucket"
$AWS s3 cp "$WORK/ec.bin" s3://ec-bucket/ec.bin >/dev/null || fail "ec put"
TAPEBERG_POOL=ec-test "$BIN" worker > "$WORK/worker-ec-archive.log" 2>&1 || { cat "$WORK/worker-ec-archive.log"; fail "worker ec archive"; }
shards=$($PSQL -c "SELECT count(*) FROM object_shards os JOIN objects o ON o.id=os.object_id JOIN buckets b ON b.id=o.bucket_id WHERE b.name='ec-bucket' AND o.key='ec.bin'")
[ "$shards" = 3 ] || fail "expected 3 EC shards, got $shards"
TAPEBERG_POOL=ec-test "$BIN" restore ec.bin 1 --bucket ec-bucket >/dev/null || fail "ec restore request"
TAPEBERG_POOL=ec-test "$BIN" worker > "$WORK/worker-ec-restore.log" 2>&1 || { cat "$WORK/worker-ec-restore.log"; fail "worker ec restore"; }
TAPEBERG_POOL=ec-test "$BIN" get ec.bin --bucket ec-bucket > "$WORK/ec.out" || fail "ec get"
cmp "$WORK/ec.bin" "$WORK/ec.out" || fail "ec bytes differ"

say "no persistent cache files under the local workspace"
left=$(find "$TMPDIR/tapeberg-cache" -maxdepth 1 -type f ! -name '.worker.lock' 2>/dev/null | wc -l)
[ "$left" -eq 0 ] || { find "$TMPDIR/tapeberg-cache" -maxdepth 1 -type f; fail "local workspace has $left leftover cache file(s)"; }

printf '\nS3 CACHE E2E PASS — Garage-backed cache, normal/multipart/EC, archive/restore\n'