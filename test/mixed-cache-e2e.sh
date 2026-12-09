#!/usr/bin/env bash
# Mixed-backend e2e: file upload cache, S3 restore cache. A tiny local
# S3-compatible server stands in for the restore bucket so this suite
# needs no external credentials; test/s3-cache-e2e.sh still exercises
# the real S3 service.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d /tmp/tapeberg-mixed-cache.XXXXXX)
BIN="$WORK/tapeberg"
PORT=${S3_MIXED_PORT:-7397}
FAKE_PORT=${FAKE_S3_PORT:-3902}
S3L="127.0.0.1:$PORT"
BUCKET=restore-bucket
SRV_PID=
FAKE_PID=
cleanup() {
  rc=$?
  [ -n "${SRV_PID:-}" ] && kill "$SRV_PID" 2>/dev/null || true
  [ -n "${FAKE_PID:-}" ] && kill "$FAKE_PID" 2>/dev/null || true
  wait "${SRV_PID:-}" 2>/dev/null || true
  wait "${FAKE_PID:-}" 2>/dev/null || true
  rm -rf "$WORK"
  scratch_catalog_exit $rc
  exit $rc
}
trap cleanup EXIT
say() { printf '\n=== %s ===\n' "$*"; }
fail() { printf '\nMIXED CACHE E2E FAIL: %s\n' "$*" >&2; exit 1; }
. "$ROOT/test/scratch-catalog.sh"

say "building tapeberg and the local restore S3"
cd "$ROOT"
go build -o "$BIN" . || fail "build tapeberg"
go build -o "$WORK/fakes3" ./test/fakes3 || fail "build fake s3"

CHANGER_DEV=$(lsscsi -g | awk '$2=="mediumx"{print $NF}')
DRIVE=$(lsscsi -g | awk '$2=="tape" && $3=="IBM"{print $(NF-1); exit}' | sed 's:/st:/nst:')
DRIVES=$(lsscsi -g | awk '$2=="tape" && $3=="IBM"{print $(NF-1)}' | sed 's:/st:/nst:' | paste -sd,)
[ -n "$DRIVE" ] || fail "no VTL tape drive found"
set -a; . "$ROOT/.env"; set +a
export TAPEBERG_CONF=/dev/null
export TAPEBERG_DRIVE="$DRIVE" TAPEBERG_DRIVES="$DRIVES" TAPEBERG_CHANGER=robot TAPEBERG_CHANGER_DEV="$CHANGER_DEV" TAPEBERG_POOL=vtl
export TAPEBERG_S3_KEY=tapeberg-test TAPEBERG_S3_SECRET=tapeberg-test-secret
export TAPEBERG_CACHE=file
export TAPEBERG_BUFFER="$WORK/generic"
export TAPEBERG_UPLOAD_CACHE=file
export TAPEBERG_UPLOAD_BUFFER="$WORK/nvme"
export TAPEBERG_RESTORE_CACHE=s3
export TAPEBERG_RESTORE_BUFFER="$WORK/restore-work"
export TAPEBERG_RESTORE_CACHE_S3_ENDPOINT="http://127.0.0.1:$FAKE_PORT"
export TAPEBERG_RESTORE_CACHE_S3_BUCKET="$BUCKET"
export TAPEBERG_RESTORE_CACHE_S3_PREFIX=mixed/
export TAPEBERG_RESTORE_CACHE_S3_REGION=us-east-1
export TAPEBERG_RESTORE_CACHE_S3_KEY=fake-key
export TAPEBERG_RESTORE_CACHE_S3_SECRET=fake-secret
export TAPEBERG_RESTORE_CACHE_S3_PATH_STYLE=true
mkdir -p "$WORK/generic" "$WORK/nvme" "$WORK/restore-work"

scratch_catalog_up
PSQL="psql $TAPEBERG_DB_URL -tAq"
AWS="aws --endpoint-url http://$S3L --region us-east-1 --no-cli-pager"
export AWS_ACCESS_KEY_ID=tapeberg-test AWS_SECRET_ACCESS_KEY=tapeberg-test-secret

say "starting local restore S3"
"$WORK/fakes3" -addr "127.0.0.1:$FAKE_PORT" -root "$WORK/s3root" -bucket "$BUCKET" > "$WORK/fake-s3.log" 2>&1 &
FAKE_PID=$!
for _ in $(seq 1 40); do
  if curl -sfI -o /dev/null "http://127.0.0.1:$FAKE_PORT/$BUCKET"; then break; fi
  sleep 0.1
done
kill -0 "$FAKE_PID" 2>/dev/null || { cat "$WORK/fake-s3.log"; fail "fake s3 died"; }

say "blanking three VTL tapes"
mtx -f "$CHANGER_DEV" unload >/dev/null 2>&1 || true
for bc in TB0001L5 TB0002L5 TB0003L5; do
  slot=$(mtx -f "$CHANGER_DEV" status | grep "VolumeTag=$bc" | sed -n 's/.*Storage Element \([0-9]*\):Full.*/\1/p')
  [ -n "$slot" ] || fail "tape $bc missing"
  mtx -f "$CHANGER_DEV" load "$slot" >/dev/null
  sleep 1
  timeout 60 mt -f "$DRIVE" rewind || fail "rewind $bc"
  timeout 120 mt -f "$DRIVE" erase || fail "erase $bc"
  timeout 60 mt -f "$DRIVE" rewind || fail "rewind $bc"
  mtx -f "$CHANGER_DEV" unload >/dev/null
done

say "starting Tapeberg S3 (file uploads, S3 restores)"
"$BIN" s3 "$S3L" > "$WORK/s3.log" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 40); do curl -sf -o /dev/null "http://$S3L/" && break; sleep 0.25; done
kill -0 "$SRV_PID" 2>/dev/null || { cat "$WORK/s3.log"; fail "s3 endpoint died"; }
$AWS s3api create-bucket --bucket vtl >/dev/null || fail "create bucket"

head -c 8388608 /dev/urandom > "$WORK/payload"
say "uploading through the file cache"
$AWS s3api put-object --bucket vtl --key mixed-key --body "$WORK/payload" >/dev/null || fail "put"
"$BIN" worker > "$WORK/worker-upload.log" 2>&1 || fail "worker upload"
sc=$($PSQL -c "SELECT storage_class FROM objects WHERE key='mixed-key'")
[ "$sc" = GLACIER ] || fail "storage class = $sc"

say "restoring into S3"
$AWS s3api restore-object --bucket vtl --key mixed-key --restore-request Days=1 >/dev/null || fail "restore request"
"$BIN" worker > "$WORK/worker-restore.log" 2>&1 || fail "worker restore"
rstate=$($PSQL -c "SELECT state FROM retrieve_requests WHERE object_id=(SELECT id FROM objects WHERE key='mixed-key') ORDER BY id DESC LIMIT 1")
[ "$rstate" = restored ] || { cat "$WORK/worker-restore.log"; fail "restore state $rstate"; }
dp=$($PSQL -c "SELECT disk_path FROM objects WHERE key='mixed-key'")
case "$dp" in s3://$BUCKET/mixed/*) ;; *) fail "restored locator = $dp" ;; esac
find "$WORK/s3root/$BUCKET" -type f | grep -q . || fail "restore bucket has no object"

say "reading back through Tapeberg"
$AWS s3api get-object --bucket vtl --key mixed-key "$WORK/out" >/dev/null || fail "get"
cmp "$WORK/payload" "$WORK/out" >/dev/null || fail "bytes differ"

say "status reports both backends"
"$BIN" status > "$WORK/status.log" 2>&1 || fail "status"
grep -q "^upload cache: " "$WORK/status.log" || { cat "$WORK/status.log"; fail "status missing upload cache"; }
grep -q "^restore cache: s3://$BUCKET/mixed/" "$WORK/status.log" || { cat "$WORK/status.log"; fail "status missing restore cache"; }

say "rm deletes from the restore backend"
"$BIN" rm mixed-key --bucket vtl >/dev/null || fail "rm"
if find "$WORK/s3root/$BUCKET" -type f | grep -q .; then fail "rm left restore objects behind"; fi

echo "MIXED CACHE E2E PASS"
exit 0