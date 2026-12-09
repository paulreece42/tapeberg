#!/usr/bin/env bash
# Tapeberg S3/Glacier wire-protocol test against the mhvtl dev rig,
# driven by the AWS CLI (SigV4-signed requests).
#
# Verifies: list-buckets, put-object, head-object (storage class flip to
# GLACIER), get-object → InvalidObjectState (Glacier contract),
# restore-object → 202, ongoing-request header, restored get byte-identical.

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d /tmp/tapeberg-s3e2e.XXXXXX)
BIN="$WORK/tapeberg"
trap 'rc=$?; rm -rf "$WORK"; [ -n "${SRV_PID:-}" ] && kill "$SRV_PID" 2>/dev/null; scratch_catalog_exit $rc' EXIT

say() { printf '\n=== %s ===\n' "$*"; }
fail() { printf '\nS3 E2E FAIL: %s\n' "$*" >&2; exit 1; }
. "$ROOT/test/scratch-catalog.sh"

# The test's own endpoint port — never the production endpoint's 7333,
# so the suite runs beside a live tapeberg-s3.service.
S3E2E_PORT=${S3E2E_PORT:-7391}
S3L="127.0.0.1:$S3E2E_PORT"

command -v aws >/dev/null || fail "awscli not installed"

say "building tapeberg"
cd "$ROOT"
go build -o "$BIN" . || fail "build failed"

CHANGER_DEV=$(lsscsi -g | awk '$2=="mediumx"{print $NF}')
ST=$(lsscsi -g | awk '$2=="tape" && $3=="IBM"{print $(NF-1); exit}')
DRIVE=${ST/\/st/\/nst}
# All three VTL drives, DTE order — RAIT shards stripe across them in
# parallel. lsscsi lists them in SCSI target order, which IS DTE order
# (verified: DTE 0/1/2 -> targets 1/2/3). Don't sort by device name: st
# numbering shuffles across mhvtl restarts (targets 1/2/3 have come up
# as st3/st1/st2), and a sorted list then writes each shard through a
# different drive than the one its tape was loaded into.
DRIVES=$(lsscsi -g | awk '$2=="tape" && $3=="IBM"{print $(NF-1)}' | sed 's:/st:/nst:' | paste -sd,)

set -a; . "$ROOT/.env"; set +a
# Hermetic: never read the host's /etc/tapeberg.conf (robot mode, no
# notification channels) — the conf file belongs to the real rig.
export TAPEBERG_CONF=/dev/null
unset TAPEBERG_TELEGRAM_TOKEN TAPEBERG_TELEGRAM_CHAT TAPEBERG_WEBHOOK_URL TAPEBERG_WEBHOOK_TOKEN
export TAPEBERG_DRIVE="$DRIVE" TAPEBERG_CHANGER=robot TAPEBERG_CHANGER_DEV="$CHANGER_DEV" TAPEBERG_POOL=vtl
export TAPEBERG_DRIVES="$DRIVES"
export TAPEBERG_BUFFER="$WORK/buffer"
export TAPEBERG_UPLOAD_BUFFER="$WORK/upload-buffer"
export TAPEBERG_RESTORE_BUFFER="$WORK/restore-buffer"
export TAPEBERG_S3_KEY="tapeberg-test" TAPEBERG_S3_SECRET="tapeberg-test-secret"
mkdir -p "$TAPEBERG_BUFFER" "$TAPEBERG_UPLOAD_BUFFER" "$TAPEBERG_RESTORE_BUFFER"

say "isolating the catalog (scratch schema — the real catalog's rows are never touched)"
scratch_catalog_up
PSQL="psql $TAPEBERG_DB_URL -tAq"
AWS="aws --endpoint-url http://$S3L --region us-east-1"

say "blanking VTL media + resetting catalog together (they MUST stay in sync)"
mtx -f "$CHANGER_DEV" unload >/dev/null 2>&1 || true  # tolerate a leftover load
for bc in TB0001L5 TB0002L5 TB0003L5 TB0004L5 TB0005L5 TB0006L5 TB0007L5 TB0008L5 TB0009L5 TB0010L5 TB0011L5 TB0012L5 TB0013L5 TB0014L5 TB0015L5 TB0016L5; do
  slot=$(mtx -f "$CHANGER_DEV" status | grep "VolumeTag=$bc" | sed 's/.*Storage Element \([0-9]*\):Full.*/\1/')
  mtx -f "$CHANGER_DEV" load "$slot" >/dev/null
  sleep 1
  mt -f "$DRIVE" rewind
  mt -f "$DRIVE" erase
  mt -f "$DRIVE" rewind
  mtx -f "$CHANGER_DEV" unload >/dev/null
done
$PSQL -c "DELETE FROM retrieve_requests WHERE object_id IN (SELECT id FROM objects WHERE bucket_id IN (SELECT id FROM buckets WHERE name='alice-bkt'));
DELETE FROM archive_requests WHERE object_id IN (SELECT id FROM objects WHERE bucket_id IN (SELECT id FROM buckets WHERE name='alice-bkt'));
DELETE FROM tape_files WHERE object_id IN (SELECT id FROM objects WHERE bucket_id IN (SELECT id FROM buckets WHERE name='alice-bkt'));
DELETE FROM objects WHERE bucket_id IN (SELECT id FROM buckets WHERE name='alice-bkt');
DELETE FROM buckets WHERE name='alice-bkt';
DELETE FROM s3_users;
DELETE FROM retrieve_requests WHERE object_id IN (SELECT id FROM objects WHERE key LIKE 's3e2e%');
DELETE FROM archive_requests WHERE object_id IN (SELECT id FROM objects WHERE key LIKE 's3e2e%');
DELETE FROM tape_files WHERE tape_id IN (SELECT id FROM tapes WHERE pool_id=(SELECT id FROM tape_pools WHERE name='vtl'));
UPDATE tapes SET state='active', written_bytes=0 WHERE pool_id=(SELECT id FROM tape_pools WHERE name='vtl');
UPDATE tape_pools SET ec_k=NULL, ec_m=NULL;
DELETE FROM objects WHERE key LIKE 's3e2e%';" >/dev/null

say "starting the S3 endpoint"
if ss -ltn 2>/dev/null | grep -q ":$S3E2E_PORT "; then
  fail "port $S3E2E_PORT already in use — set S3E2E_PORT to a free port"
fi
"$BIN" s3 "$S3L" &
SRV_PID=$!
for _ in $(seq 1 30); do curl -s -o /dev/null "http://$S3L/" && break; sleep 0.5; done
kill -0 $SRV_PID 2>/dev/null || fail "s3 endpoint died at startup"

export AWS_ACCESS_KEY_ID="$TAPEBERG_S3_KEY" AWS_SECRET_ACCESS_KEY="$TAPEBERG_S3_SECRET"

say "create-bucket: binds to this rig's pool (vtl)"
$AWS s3api create-bucket --bucket vtl || fail "create-bucket failed"
bp=$($PSQL -c "SELECT pool FROM buckets WHERE name='vtl'")
[ "$bp" = vtl ] || fail "bucket vtl should be bound to pool vtl, got '$bp'"

say "object keys never become filesystem paths (path-traversal regression)"
# Signed raw requests: curl --path-as-is keeps '..' exactly as an attacker
# would send it (awscli/botocore may normalize). The endpoint has no
# ServeMux, so nothing upstream cleans the path for us.
$AWS s3api create-bucket --bucket s3e2e-keys >/dev/null || fail "create-bucket s3e2e-keys"
SIGCURL=(curl -s --aws-sigv4 "aws:amz:us-east-1:s3" --user "$TAPEBERG_S3_KEY:$TAPEBERG_S3_SECRET")
# Control: a legit nested key, signed the same way, must work (and used
# to fail: staging at BUFFER/<key> needed the key's directories to exist).
code=$("${SIGCURL[@]}" -X PUT --data-binary 'nested-ok' -o "$WORK/nested.out" -w '%{http_code}' "http://$S3L/s3e2e-keys/dir/sub/file.txt")
[ "$code" = 200 ] || fail "signed PUT of nested key dir/sub/file.txt: HTTP $code $(cat "$WORK/nested.out")"
dp=$($PSQL -c "SELECT o.disk_path FROM objects o JOIN buckets b ON b.id=o.bucket_id WHERE b.name='s3e2e-keys' AND o.key='dir/sub/file.txt' AND o.deleted_at IS NULL")
case "$dp" in "$TAPEBERG_UPLOAD_BUFFER"/obj-*) ;; *) fail "nested key staged at '$dp', want $TAPEBERG_UPLOAD_BUFFER/obj-*";; esac
[ "$(cat "$dp")" = nested-ok ] || fail "staged bytes of the nested key differ"
for variant in "../escape-1" "a/../../escape-3"; do
  code=$("${SIGCURL[@]}" --path-as-is -X PUT --data-binary 'PWNED' -o "$WORK/trav.out" -w '%{http_code}' "http://$S3L/s3e2e-keys/$variant")
  [ "$code" = 400 ] && grep -q InvalidArgument "$WORK/trav.out" \
    || fail "signed traversal key '$variant' not refused with 400 InvalidArgument: HTTP $code $(cat "$WORK/trav.out")"
done
# The same attack against an UNSIGNED dev-mode endpoint — no users and no
# static key, which is how a fresh install (and the reference rig) runs.
# There auth lets everything through, so the key check is all that stands
# between a request and the filesystem; '%2F' variants (which signing
# canonicalizes differently) reach it too. Must run before any user exists.
DEVPORT=$((S3E2E_PORT + 2))
[ "$($PSQL -c "SELECT count(*) FROM s3_users")" = 0 ] || fail "dev-mode probe needs a catalog without users"
env -u TAPEBERG_S3_KEY -u TAPEBERG_S3_SECRET "$BIN" s3 "127.0.0.1:$DEVPORT" > "$WORK/devsrv.log" 2>&1 &
DEV_PID=$!
for _ in $(seq 1 30); do curl -s -o /dev/null "http://127.0.0.1:$DEVPORT/" && break; sleep 0.3; done
grep -q 'UNSIGNED dev mode' "$WORK/devsrv.log" || { kill $DEV_PID; fail "second endpoint is not in dev mode: $(cat "$WORK/devsrv.log")"; }
for variant in "../escape-4" "..%2Fescape-5" "a/../../escape-6" "a%2F..%2F..%2Fescape-7"; do
  code=$(curl -s --path-as-is -X PUT --data-binary 'PWNED' -o "$WORK/trav.out" -w '%{http_code}' "http://127.0.0.1:$DEVPORT/s3e2e-keys/$variant")
  if [ "$code" != 400 ] || ! grep -q InvalidArgument "$WORK/trav.out"; then
    kill $DEV_PID; fail "unsigned traversal key '$variant' not refused with 400 InvalidArgument: HTTP $code $(cat "$WORK/trav.out")"
  fi
done
kill $DEV_PID; wait $DEV_PID 2>/dev/null || true
for n in 1 3 4 5 6 7; do
  [ ! -e "$WORK/escape-$n" ] || fail "path traversal wrote $WORK/escape-$n"
done
[ "$($PSQL -c "SELECT count(*) FROM objects WHERE key LIKE '%..%'")" = 0 ] || fail "a traversal key reached the catalog"
$AWS s3api delete-object --bucket s3e2e-keys --key dir/sub/file.txt >/dev/null || fail "delete nested key"
echo "nested keys stage as obj-*; '../' keys refused before touching disk or catalog"

say "list-buckets"
$AWS s3api list-buckets --query "Buckets[].Name" --output text | grep -qw vtl || fail "bucket not listed"

say "put-object (5 MiB)"
dd if=/dev/urandom of="$WORK/obj" bs=1M count=5 status=none
ETAG=$($AWS s3api put-object --bucket vtl --key s3e2e-obj --body "$WORK/obj" \
  --metadata rgwx-source-mtime=1700000000,rgwx-source-etag=abc123,rgwx-source-key=s3e2e-obj,rgwx-source-version-id=null,rgwx-versioned-epoch=1 \
  --query ETag --output text)
[ -n "$ETAG" ] || fail "put-object returned no ETag"
echo "put ETag: $ETAG"
sha=$(md5sum "$WORK/obj" | cut -d' ' -f1)
[ "$ETAG" = "\"$sha\"" ] || fail "ETag does not match client-side md5 (S3 contract: single-put ETag is the content md5)"

say "head-object while disk-buffered (STANDARD)"
$AWS s3api head-object --bucket vtl --key s3e2e-obj > "$WORK/head1.json"
grep -q '"StorageClass"' "$WORK/head1.json" && fail "fresh object should not report a storage class"

say "worker: archive to tape"
"$BIN" worker
# The bucket binding must have queued the archive in pool vtl.
ap=$($PSQL -c "SELECT r.pool FROM archive_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='s3e2e-obj' ORDER BY r.id DESC LIMIT 1")
[ "$ap" = vtl ] || fail "archive request should be pool vtl (bucket binding), got '$ap'"

say "head-object after archive (GLACIER)"
$AWS s3api head-object --bucket vtl --key s3e2e-obj > "$WORK/head2.json"
grep -q '"StorageClass": "GLACIER"' "$WORK/head2.json" || fail "archived object should report GLACIER"
# Single-part GLACIER HEAD must carry the archived size and user
# metadata. Go's net/http does not add Content-Length to a body-less
# HEAD, so the server sets it explicitly; RGW reads it during
# cloud-tier restore/size accounting.
python3 - "$WORK/head2.json" <<'PY' || fail "single-part GLACIER HEAD must include size and user metadata"
import json, sys
h = json.load(open(sys.argv[1]))
want_size = 5 * 1024 * 1024
assert h.get("ContentLength") == want_size, h
got = {k.lower(): v for k, v in h.get("Metadata", {}).items()}
want = {
    "rgwx-source-mtime": "1700000000",
    "rgwx-source-etag": "abc123",
    "rgwx-source-key": "s3e2e-obj",
    "rgwx-source-version-id": "null",
    "rgwx-versioned-epoch": "1",
}
assert got == want, (got, want)
PY

say "get-object on tape-only object → InvalidObjectState (Glacier contract)"
if $AWS s3api get-object --bucket vtl --key s3e2e-obj "$WORK/out-early" 2>"$WORK/geterr"; then
  fail "get-object should have failed on a GLACIER object"
fi
grep -q "InvalidObjectState" "$WORK/geterr" || fail "expected InvalidObjectState, got: $(cat "$WORK/geterr")"
echo "refused with InvalidObjectState as expected"

say "restore-object (Days=2) → 202"
$AWS s3api restore-object --bucket vtl --key s3e2e-obj --restore-request Days=2 || fail "restore-object failed"

say "head-object during restore (ongoing-request=true)"
$AWS s3api head-object --bucket vtl --key s3e2e-obj > "$WORK/head3.json"
python3 - "$WORK/head3.json" <<'PYEOF' || fail "expected x-amz-restore ongoing-request=true"
import json, sys
r = json.load(open(sys.argv[1])).get("Restore", "")
exit(0 if 'ongoing-request="true"' in r else 1)
PYEOF

say "second restore → RestoreAlreadyInProgress (409)"
if $AWS s3api restore-object --bucket vtl --key s3e2e-obj --restore-request Days=2 2>"$WORK/restoreerr"; then
  echo "note: second restore accepted (200/202) rather than 409"
else
  grep -q "RestoreAlreadyInProgress" "$WORK/restoreerr" && echo "409 RestoreAlreadyInProgress as expected"
fi

say "worker: drain the restore"
"$BIN" worker

say "head-object after restore (ongoing-request=false, expiry)"
$AWS s3api head-object --bucket vtl --key s3e2e-obj > "$WORK/head4.json"
python3 - "$WORK/head4.json" <<'PYEOF' || fail "expected ongoing-request=false with expiry-date after restore"
import json, sys
r = json.load(open(sys.argv[1])).get("Restore", "")
exit(0 if 'ongoing-request="false"' in r and "expiry-date" in r else 1)
PYEOF

say "get-object restored → byte-identical"
$AWS s3api get-object --bucket vtl --key s3e2e-obj "$WORK/out" >/dev/null || fail "restored get-object failed"
cmp "$WORK/obj" "$WORK/out" || fail "restored bytes differ from upload"

say "list-objects-v2"
$AWS s3api list-objects-v2 --bucket vtl --prefix s3e2e --query "Contents[].Key" --output text | grep -q s3e2e-obj || fail "object not listed"

say "multipart: 240MB via awscli (bigger than any single 100MB tape)"
dd if=/dev/urandom of="$WORK/big" bs=1M count=240 status=none
$AWS s3 cp "$WORK/big" s3://vtl/s3e2e-mp-big \
  --metadata rgwx-source-mtime=1700000001,rgwx-source-key=s3e2e-mp-big >/dev/null || fail "multipart upload failed"
sz=$($AWS s3api head-object --bucket vtl --key s3e2e-mp-big --query ContentLength --output text)
[ "$sz" = 251658240 ] || fail "completed multipart size should be 240MiB, got $sz"

say "worker: 30 part archives across multiple tapes"
"$BIN" worker || fail "worker failed archiving parts"
sc=$($PSQL -c "SELECT storage_class FROM objects WHERE key='s3e2e-mp-big'")
[ "$sc" = GLACIER ] || fail "object should be GLACIER after all parts archived, got $sc"
# Metadata supplied at CreateMultipartUpload must survive completion
# and be served on the multipart GLACIER HEAD path.
$AWS s3api head-object --bucket vtl --key s3e2e-mp-big > "$WORK/mp-head.json"
python3 - "$WORK/mp-head.json" <<'PY' || fail "multipart user metadata did not survive archive"
import json, sys
h = json.load(open(sys.argv[1]))
got = {k.lower(): v for k, v in h.get("Metadata", {}).items()}
want = {
    "rgwx-source-mtime": "1700000001",
    "rgwx-source-key": "s3e2e-mp-big",
}
assert got == want, (got, want)
PY
ntapes=$($PSQL -c "SELECT count(DISTINCT t.barcode) FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-mp-big'")
[ "$ntapes" -ge 2 ] || fail "240MB should span multiple tapes, found $ntapes"

say "get on tape-only multipart → InvalidObjectState (Glacier contract)"
if $AWS s3api get-object --bucket vtl --key s3e2e-mp-big "$WORK/mp-early" 2>"$WORK/mperr"; then
  fail "get-object should have failed on a GLACIER multipart object"
fi
grep -q "InvalidObjectState" "$WORK/mperr" || fail "expected InvalidObjectState, got: $(cat "$WORK/mperr")"

say "restore multipart → 202; worker materializes all parts"
$AWS s3api restore-object --bucket vtl --key s3e2e-mp-big --restore-request Days=2 || fail "restore-object failed"
"$BIN" worker || fail "worker failed restoring parts"
rstate=$($PSQL -c "SELECT r.state FROM retrieve_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='s3e2e-mp-big' ORDER BY r.id DESC LIMIT 1")
[ "$rstate" = restored ] || fail "multipart restore ended '$rstate': $($PSQL -c "SELECT left(COALESCE(r.error,''),160) FROM retrieve_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='s3e2e-mp-big' ORDER BY r.id DESC LIMIT 1")"

say "multipart GET → byte-identical (the API-layer merge)"
$AWS s3 cp s3://vtl/s3e2e-mp-big "$WORK/mp-out" >/dev/null || fail "multipart get failed"
cmp "$WORK/big" "$WORK/mp-out" || fail "merged bytes differ from upload"

say "ranged GET into the middle of a multipart object"
$AWS s3api get-object --bucket vtl --key s3e2e-mp-big --range bytes=100000000-100010000 "$WORK/mp-range" >/dev/null || fail "ranged get failed"
dd if="$WORK/big" bs=1 skip=100000000 count=10001 status=none of="$WORK/mp-range-expected"
cmp "$WORK/mp-range-expected" "$WORK/mp-range" || fail "ranged merge differs"

say "multipart restore: read parts in physical tape order, not part order"
# Eager archiving writes parts as their uploads finish. Upload in reverse
# (with spacing so the queue order is deterministic) and assert the
# restore path reads the resulting tape layout forwards, not backwards.
dd if=/dev/urandom of="$WORK/mpr1" bs=1M count=6 status=none
dd if=/dev/urandom of="$WORK/mpr2" bs=1M count=6 status=none
dd if=/dev/urandom of="$WORK/mpr3" bs=1M count=1 status=none
cat "$WORK/mpr1" "$WORK/mpr2" "$WORK/mpr3" > "$WORK/mpr-want"
UPR=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-mp-reverse --query UploadId --output text) \
  || fail "reverse-part multipart initiate failed"
declare -A MPRET
for n in 3 2 1; do
  MPRET[$n]=$($AWS s3api upload-part --bucket vtl --key s3e2e-mp-reverse --upload-id "$UPR" \
    --part-number "$n" --body "$WORK/mpr$n" --query ETag --output text | tr -d '"') \
    || fail "reverse-part upload of part $n failed"
  sleep 1
done
"$BIN" worker >/dev/null || fail "worker failed archiving reverse-part fixture"
MP_TAPES=$($PSQL -c "SELECT count(DISTINCT t.id) FROM object_parts op JOIN tape_files tf ON tf.object_id=op.object_id AND tf.part_number=op.part_number JOIN tapes t ON t.id=tf.tape_id JOIN objects o ON o.id=op.object_id WHERE o.key='s3e2e-mp-reverse'")
[ "$MP_TAPES" = 1 ] || fail "reverse-part fixture should fit one tape, used $MP_TAPES"
MP_PHYS=$($PSQL -c "SELECT op.part_number FROM object_parts op JOIN tape_files tf ON tf.object_id=op.object_id AND tf.part_number=op.part_number JOIN tapes t ON t.id=tf.tape_id JOIN objects o ON o.id=op.object_id WHERE o.key='s3e2e-mp-reverse' ORDER BY t.barcode, tf.physical_file")
[ "$MP_PHYS" = $'3\n2\n1' ] || fail "reverse-part fixture did not create reverse physical order: $MP_PHYS"
MPJSON=$(printf '{"Parts":[{"ETag":"%s","PartNumber":1},{"ETag":"%s","PartNumber":2},{"ETag":"%s","PartNumber":3}]}' \
  "${MPRET[1]}" "${MPRET[2]}" "${MPRET[3]}")
$AWS s3api complete-multipart-upload --bucket vtl --key s3e2e-mp-reverse --upload-id "$UPR" \
  --multipart-upload "$MPJSON" >/dev/null || fail "reverse-part multipart complete failed"
$AWS s3api restore-object --bucket vtl --key s3e2e-mp-reverse --restore-request Days=1 >/dev/null \
  || fail "reverse-part restore request failed"
"$BIN" worker > "$WORK/mp-reverse-restore.log" 2>&1 || fail "reverse-part restore worker failed"
MP_READ=$(sed -n 's/.*worker: restoring s3e2e-mp-reverse part \([0-9][0-9]*\) from tape.*/\1/p' "$WORK/mp-reverse-restore.log")
[ "$MP_READ" = "$MP_PHYS" ] || fail "restore read parts in order [$MP_READ], want physical tape order [$MP_PHYS]"
$AWS s3 cp s3://vtl/s3e2e-mp-reverse "$WORK/mpr-out" >/dev/null || fail "reverse-part get failed"
cmp "$WORK/mpr-want" "$WORK/mpr-out" || fail "reverse-part restore bytes differ"

say "cloud-tier idempotency: same-bytes re-PUT, multipart re-init, duplicate complete"
printf 'idempotent-body-A' > "$WORK/idem-a"
printf 'idempotent-body-B' > "$WORK/idem-b"  # same length, different bytes
IDEM_META="rgwx-source-key=s3e2e-idem-single,rgwx-source-mtime=1"
E1=$($AWS s3api put-object --bucket vtl --key s3e2e-idem-single --body "$WORK/idem-a" --metadata "$IDEM_META" --query ETag --output text)
E2=$($AWS s3api put-object --bucket vtl --key s3e2e-idem-single --body "$WORK/idem-a" --metadata "$IDEM_META" --query ETag --output text) \
  || fail "identical cloud-tier re-PUT should succeed"
[ "$E1" = "$E2" ] || fail "identical cloud-tier re-PUT should return the existing ETag"
if $AWS s3api put-object --bucket vtl --key s3e2e-idem-single --body "$WORK/idem-b" --metadata "$IDEM_META" >/dev/null 2>&1; then
  fail "different-bytes cloud-tier re-PUT must stay 409"
fi
if $AWS s3api put-object --bucket vtl --key s3e2e-idem-single --body "$WORK/idem-a" >/dev/null 2>&1; then
  fail "normal (non-cloud-tier) re-PUT must keep v0 no-overwrite 409"
fi

printf 'multipart-idem-body' > "$WORK/mpidem"
printf 'multipart-idem-bodY' > "$WORK/mpidem2"  # same length, different bytes
MP_META="rgwx-source-key=s3e2e-idem-mp,rgwx-source-mtime=2"
UP1=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-idem-mp --metadata "$MP_META" --query UploadId --output text)
P1=$($AWS s3api upload-part --bucket vtl --key s3e2e-idem-mp --upload-id "$UP1" --part-number 1 --body "$WORK/mpidem" --query ETag --output text)
MP1="Parts=[{ETag=$P1,PartNumber=1}]"
CE1=$($AWS s3api complete-multipart-upload --bucket vtl --key s3e2e-idem-mp --upload-id "$UP1" --multipart-upload "$MP1" --query ETag --output text | tr -d '"')
[ -n "$CE1" ] || fail "first multipart complete returned no ETag"
# Exact duplicate CompleteMultipartUpload after success: idempotent replay.
CE2=$($AWS s3api complete-multipart-upload --bucket vtl --key s3e2e-idem-mp --upload-id "$UP1" --multipart-upload "$MP1" --query ETag --output text | tr -d '"') \
  || fail "duplicate complete should succeed"
[ "$CE2" = "$CE1" ] || fail "duplicate complete should return the completed ETag"
# Re-initiate over the completed object: same bytes must succeed and
# leave exactly one live object.
UP2=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-idem-mp --metadata "$MP_META" --query UploadId --output text)
P2=$($AWS s3api upload-part --bucket vtl --key s3e2e-idem-mp --upload-id "$UP2" --part-number 1 --body "$WORK/mpidem" --query ETag --output text)
MP2="Parts=[{ETag=$P2,PartNumber=1}]"
CE3=$($AWS s3api complete-multipart-upload --bucket vtl --key s3e2e-idem-mp --upload-id "$UP2" --multipart-upload "$MP2" --query ETag --output text | tr -d '"') \
  || fail "identical multipart re-init should succeed"
[ "$CE3" = "$CE1" ] || fail "identical multipart re-init should return the existing ETag"
[ "$($PSQL -c "SELECT count(*) FROM objects WHERE key='s3e2e-idem-mp' AND deleted_at IS NULL")" = 1 ] || fail "idempotent multipart re-init left duplicate live objects"
# Re-initiate with different bytes: must stay 409 and leave the old
# object untouched.
UP3=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-idem-mp --metadata "$MP_META" --query UploadId --output text)
P3=$($AWS s3api upload-part --bucket vtl --key s3e2e-idem-mp --upload-id "$UP3" --part-number 1 --body "$WORK/mpidem2" --query ETag --output text)
MP3="Parts=[{ETag=$P3,PartNumber=1}]"
if $AWS s3api complete-multipart-upload --bucket vtl --key s3e2e-idem-mp --upload-id "$UP3" --multipart-upload "$MP3" >/dev/null 2>&1; then
  fail "different-bytes multipart re-init must stay 409"
fi
$AWS s3api abort-multipart-upload --bucket vtl --key s3e2e-idem-mp --upload-id "$UP3" >/dev/null 2>&1 || fail "abort of rejected re-upload failed"

# The handoff report must see in-progress cloud-tier uploads by their
# logical key (their row key is a temporary upload key) and must not
# call a bucket safe while one is in flight.
UPV=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-verify-mp --metadata "rgwx-source-key=s3e2e-verify-mp" --query UploadId --output text)
if "$BIN" verify vtl s3e2e-verify-mp --json > "$WORK/verify-uploading.json" 2> "$WORK/verify-uploading.err"; then
  fail "verify must exit nonzero while a cloud-tier multipart upload is in flight"
fi
python3 -c '
import json, sys
d = json.load(open(sys.argv[1]))
assert d["objects"] == 1 and d["uploading"] == 1 and d["durable"] is False, d
e = d["entries"][0]
assert e["key"] == "s3e2e-verify-mp", e
assert e["state"] == "uploading" and e["safe"] is False, e
' "$WORK/verify-uploading.json" || fail "verify did not report the logical key of an in-flight cloud-tier upload"
$AWS s3api abort-multipart-upload --bucket vtl --key s3e2e-verify-mp --upload-id "$UPV" >/dev/null 2>&1 || fail "abort of verify fixture failed"

say "tar-pipe: s3cmd multipart streaming upload"
mkdir -p "$WORK/tarsrc"
echo "tapeberg-tar-pipe-$RANDOM" > "$WORK/tarsrc/hello.txt"
dd if=/dev/urandom of="$WORK/tarsrc/blob.bin" bs=1M count=12 status=none
cat > "$WORK/s3cfg" <<CFG
[default]
access_key = $TAPEBERG_S3_KEY
secret_key = $TAPEBERG_S3_SECRET
host_base = $S3L
host_bucket = $S3L
use_https = False
enable_multipart = True
multipart_chunk_size_mb = 5
CFG
tar -C "$WORK/tarsrc" -cf - . | s3cmd --config "$WORK/s3cfg" put - s3://vtl/s3e2e-tar-pipe >/dev/null || fail "s3cmd streaming put failed"
"$BIN" worker || fail "worker failed archiving tar-pipe parts"
$AWS s3api restore-object --bucket vtl --key s3e2e-tar-pipe --restore-request Days=1 || fail "tar-pipe restore failed"
"$BIN" worker || fail "worker failed restoring tar-pipe"
# The restore cache override must receive the restored parts; the
# upload/generic buffer must not.
TAR_OID=$($PSQL -c "SELECT id FROM objects WHERE key='s3e2e-tar-pipe'")
PART_DP=$($PSQL -c "SELECT disk_path FROM object_parts WHERE object_id=$TAR_OID AND part_number=1")
case "$PART_DP" in
  "$TAPEBERG_RESTORE_BUFFER"/part-*) ;;
  *) fail "tar-pipe part restored to '$PART_DP', want $TAPEBERG_RESTORE_BUFFER" ;;
esac
if ls "$TAPEBERG_BUFFER"/part-"$TAR_OID"-* "$TAPEBERG_UPLOAD_BUFFER"/part-"$TAR_OID"-* 2>/dev/null | grep -q .; then
  fail "tar-pipe restore wrote parts into the upload buffer"
fi

say "tar-pipe read-back: s3cmd streaming get | tar -t"
s3cmd --config "$WORK/s3cfg" get s3://vtl/s3e2e-tar-pipe - 2>/dev/null | tar -tf - | grep -q hello.txt || fail "tar-pipe round-trip failed"

say "abort multipart upload: eager archives → tombstone, not data loss"
UPID=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-mp-abort --query UploadId --output text)
$AWS s3api upload-part --bucket vtl --key s3e2e-mp-abort --upload-id "$UPID" --part-number 1 --body "$WORK/obj" >/dev/null || fail "upload-part failed"
# Run the worker: the part is EAGERLY archived (buffer disk reclaimed).
"$BIN" worker >/dev/null || fail "worker failed archiving the aborted upload's part"
[ -n "$($PSQL -c "SELECT 1 FROM tape_files tf JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-mp-abort'")" ] || fail "part should be on tape already (eager archive)"
PARTPATH=$($PSQL -c "SELECT disk_path FROM object_parts WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-mp-abort')")
[ "$PARTPATH" = "" ] || fail "archived part should have no disk copy (worker already reclaimed it)"
$AWS s3api abort-multipart-upload --bucket vtl --key s3e2e-mp-abort --upload-id "$UPID" || fail "abort failed"
if $AWS s3api head-object --bucket vtl --key s3e2e-mp-abort >/dev/null 2>&1; then
  fail "aborted upload should not be visible"
fi
# The abort left a tombstone: tape bytes stay (dead, repack reclaims),
# queued archives cancelled, nothing orphaned.
[ "$($PSQL -c "SELECT count(*) FROM objects WHERE key='s3e2e-mp-abort' AND deleted_at IS NOT NULL")" = 1 ] || fail "abort must tombstone the object"
[ "$($PSQL -c "SELECT count(*) FROM archive_requests a JOIN objects o ON o.id=a.object_id WHERE o.key='s3e2e-mp-abort' AND a.state IN ('pending','assigned')")" = 0 ] || fail "abort must cancel queued archives"
[ "$($PSQL -c "SELECT count(*) FROM tape_files tf JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-mp-abort'")" -ge 1 ] || fail "tombstone must keep the dead tape placements for repack accounting"
ABOID=$($PSQL -c "SELECT id FROM objects WHERE key='s3e2e-mp-abort'")
ls "$TAPEBERG_UPLOAD_BUFFER"/part-"$ABOID"-* 2>/dev/null | grep -q . && fail "abort left buffered part files on disk"

# Undo the aborted part's tape footprint surgically (only ITS rows and
# bytes — the tape may hold live data) so later placement sections see
# the fill order they were designed around. Stale physical bytes stay
# on the tape; a mid-write EOM is a handled retry, not a failure.
$PSQL -c "UPDATE tapes SET written_bytes = written_bytes -
        (SELECT COALESCE(sum(size_bytes),0) FROM tape_files
          WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-mp-abort'))
        WHERE id IN (SELECT DISTINCT tape_id FROM tape_files
          WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-mp-abort'));
        DELETE FROM tape_files WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-mp-abort');
        DELETE FROM object_shards WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-mp-abort');" >/dev/null

say "multipart part size policy (min on complete, max on upload)"
# A second endpoint with tape-sized limits, so stock-client sections
# above keep the protocol 5MiB floor.
S3L2="127.0.0.1:7392"
TAPEBERG_S3_LISTEN="$S3L2" TAPEBERG_PART_MIN_BYTES=$((32*1024*1024)) TAPEBERG_PART_MAX_BYTES=$((48*1024*1024)) \
  "$BIN" s3 >/dev/null 2>&1 &
SRV2_PID=$!
sleep 1
AWS2="$AWS --endpoint-url http://$S3L2"
UP2=$($AWS2 s3api create-multipart-upload --bucket vtl --key s3e2e-partsize --query UploadId --output text)
head -c 16MiB /dev/urandom > "$WORK/ps-p1"; head -c 16MiB /dev/urandom > "$WORK/ps-p2"
$AWS2 s3api upload-part --bucket vtl --key s3e2e-partsize --upload-id "$UP2" --part-number 1 --body "$WORK/ps-p1" >/dev/null || fail "small part upload itself must be accepted (S3 defers to complete)"
$AWS2 s3api upload-part --bucket vtl --key s3e2e-partsize --upload-id "$UP2" --part-number 2 --body "$WORK/ps-p2" >/dev/null || fail "small final part upload must be accepted"
E1=$($AWS2 s3api complete-multipart-upload --bucket vtl --key s3e2e-partsize --upload-id "$UP2" --multipart-upload "Parts=[{ETag=$($AWS2 s3api list-parts --bucket vtl --key s3e2e-partsize --upload-id "$UP2" --query 'Parts[0].ETag' --output text),PartNumber=1},{ETag=$($AWS2 s3api list-parts --bucket vtl --key s3e2e-partsize --upload-id "$UP2" --query 'Parts[1].ETag' --output text),PartNumber=2}]" 2>&1) && fail "complete must reject undersized non-final part"
echo "$E1" | grep -q EntityTooSmall || fail "expected EntityTooSmall, got: $E1"
head -c 49MiB /dev/urandom > "$WORK/ps-big"
E2=$($AWS2 s3api upload-part --bucket vtl --key s3e2e-partsize --upload-id "$UP2" --part-number 3 --body "$WORK/ps-big" 2>&1) && fail "oversized part must be rejected at upload"
echo "$E2" | grep -q EntityTooLarge || fail "expected EntityTooLarge, got: $E2"
# The accepted (but never completable) parts are queued for eager
# archive — abort the upload to cancel them, or they'd land on tape and
# skew every later placement assertion.
$AWS2 s3api abort-multipart-upload --bucket vtl --key s3e2e-partsize --upload-id "$UP2" || fail "abort of the partsize upload failed"
[ "$($PSQL -c "SELECT count(*) FROM archive_requests a JOIN objects o ON o.id=a.object_id WHERE o.key='s3e2e-partsize' AND a.state IN ('pending','assigned')")" = 0 ] || fail "partsize abort must cancel its queued part archives"
kill $SRV2_PID 2>/dev/null || true

say "lifecycle: abandoned multipart uploads expire (worker janitor)"
UPID3=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-mp-stale --query UploadId --output text)
$AWS s3api upload-part --bucket vtl --key s3e2e-mp-stale --upload-id "$UPID3" --part-number 1 --body "$WORK/obj" >/dev/null || fail "upload-part (stale) failed"
UPID4=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-mp-fresh --query UploadId --output text)
$AWS s3api upload-part --bucket vtl --key s3e2e-mp-fresh --upload-id "$UPID4" --part-number 1 --body "$WORK/obj" >/dev/null || fail "upload-part (fresh) failed"
# Age ONLY the stale one past the TTL (default 7 days).
$PSQL -c "UPDATE objects SET created_at = now() - interval '8 days' WHERE key='s3e2e-mp-stale'" >/dev/null
"$BIN" worker > "$WORK/janitor.log" 2>&1 || fail "worker failed running the upload janitor"
grep -q "s3e2e-mp-stale.*tombstoned" "$WORK/janitor.log" || fail "janitor did not expire the stale upload: $(tail -2 "$WORK/janitor.log")"
[ "$($PSQL -c "SELECT count(*) FROM objects WHERE key='s3e2e-mp-stale' AND deleted_at IS NOT NULL")" = 1 ] || fail "stale upload must be tombstoned"
[ "$($PSQL -c "SELECT count(*) FROM archive_requests a JOIN objects o ON o.id=a.object_id WHERE o.key='s3e2e-mp-stale' AND a.state IN ('pending','assigned')")" = 0 ] || fail "janitor must cancel the stale upload's queued archives"
[ "$($PSQL -c "SELECT count(*) FROM objects WHERE key='s3e2e-mp-fresh' AND deleted_at IS NULL AND upload_id IS NOT NULL")" = 1 ] || fail "fresh upload must NOT be expired"
ls "$TAPEBERG_UPLOAD_BUFFER"/part-$(  $PSQL -c "SELECT id FROM objects WHERE key='s3e2e-mp-stale'")-* 2>/dev/null | grep -q . && fail "janitor left the stale upload's buffered part on disk"
$AWS s3api abort-multipart-upload --bucket vtl --key s3e2e-mp-fresh --upload-id "$UPID4" || fail "fresh upload cleanup abort failed"
# Same as the abort section: undo the stale part's tape footprint so
# later placement sections see the fill order they were designed for.
$PSQL -c "UPDATE tapes SET written_bytes = written_bytes -
        (SELECT COALESCE(sum(size_bytes),0) FROM tape_files
          WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-mp-stale'))
        WHERE id IN (SELECT DISTINCT tape_id FROM tape_files
          WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-mp-stale'));
        DELETE FROM tape_files WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-mp-stale');
        DELETE FROM object_shards WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-mp-stale');" >/dev/null

say "SigV4 is enforced (bad signature rejected)"
if AWS_SECRET_ACCESS_KEY="wrong-secret" $AWS s3api list-buckets >/dev/null 2>&1; then
  fail "bad credentials were accepted"
fi
echo "bad signature rejected"

say "S3 ETag: md5 on single put, 409 on live duplicate, delete unbricks the key"
ET=$($AWS s3api put-object --bucket vtl --key s3e2e-etag --body "$WORK/obj" --query ETag --output text | tr -d '"')
[ "$ET" = "$(md5sum "$WORK/obj" | awk '{print $1}')" ] || fail "single-put ETag must be the content md5 (got $ET, want $(md5sum "$WORK/obj" | awk '{print $1}'))"
H=$($AWS s3api head-object --bucket vtl --key s3e2e-etag --query ETag --output text | tr -d '"')
[ "$H" = "$ET" ] || fail "HEAD must present the same ETag (got $H)"
$AWS s3api put-object --bucket vtl --key s3e2e-etag --body "$WORK/obj" >/dev/null 2>&1 && fail "duplicate put must 409 (no overwrite)"
$AWS s3api delete-object --bucket vtl --key s3e2e-etag || fail "delete failed"
ET2=$($AWS s3api put-object --bucket vtl --key s3e2e-etag --body "$WORK/obj" --query ETag --output text | tr -d '"') || fail "delete-then-reput must work (was bricked by the v0 unique constraint)"
[ "$ET2" = "$ET" ] || fail "re-put ETag must match"
$AWS s3api delete-object --bucket vtl --key s3e2e-etag || fail "cleanup delete failed"

say "auth: builtin DB users, tenancy, key rotation (RGW-style)"
[ "$($PSQL -c "SELECT count(*) FROM s3_users")" = 0 ] || fail "expected no users at this point"
uout=$("$BIN" user add alice --full-name "Alice Example" --email alice@example.com 2>&1)
AK=$(echo "$uout" | awk '/^access_key:/{print $2}')
SK=$(echo "$uout" | awk '/^secret_key:/{print $2}')
[ -n "$AK" ] && [ -n "$SK" ] || fail "user add printed no keys"
if $AWS s3api list-buckets >/dev/null 2>&1; then
  fail "static env key must stop working once DB users exist"
fi
export AWS_ACCESS_KEY_ID="$AK" AWS_SECRET_ACCESS_KEY="$SK"
$AWS s3api create-bucket --bucket alice-bkt || fail "alice create-bucket failed"
$AWS s3api list-buckets --query "Buckets[].Name" --output text | grep -qw alice-bkt || fail "alice's bucket not listed"
if $AWS s3api list-buckets --query "Buckets[].Name" --output text | grep -qw vtl; then
  fail "alice must not see the system bucket"
fi
echo "tenancy" > "$WORK/hi"
$AWS s3api put-object --bucket alice-bkt --key alice-hi --body "$WORK/hi" >/dev/null || fail "alice put failed"
"$BIN" worker >/dev/null || fail "worker failed archiving alice's object"
$AWS s3api list-objects-v2 --bucket alice-bkt --query "Contents[].Key" --output text | grep -qw alice-hi || fail "alice cannot list her object"
if $AWS s3api list-objects-v2 --bucket vtl >/dev/null 2>&1; then
  fail "alice must not list another tenant's bucket"
fi
if $AWS s3api get-object --bucket vtl --key s3e2e-obj "$WORK/tx" >/dev/null 2>&1; then
  fail "alice must not read another tenant's object"
fi

say "multipart tenancy: initiation is guarded like put (issue #31)"
EMPID=$($AWS s3api create-multipart-upload --bucket alice-bkt --key alice-mp-tx --query UploadId --output text | tr -d '"')
[ -n "$EMPID" ] || fail "alice could not initiate multipart in her own bucket"
$AWS s3api abort-multipart-upload --bucket alice-bkt --key alice-mp-tx --upload-id "$EMPID" >/dev/null || fail "abort of own upload failed"
if $AWS s3api create-multipart-upload --bucket vtl --key alice-mp-foreign >/dev/null 2>&1; then
  fail "alice must not initiate multipart into another tenant's bucket (uploads would squat foreign keys)"
fi

say "uploads pin their pool — re-binding mid-upload cannot split them (issue #39)"
# alice-bkt is bound to vtl. Initiate an upload (pool pinned now), then
# re-bind the bucket: parts must STILL queue for vtl. The old code
# resolved the bucket's pool per UploadPart, so parts landing after the
# rebind queued for the new pool — one object's tape files spanning two
# pools, placementPool returning errSpansPools, every restore of it
# failing forever.
UPLL=$($AWS s3api create-multipart-upload --bucket alice-bkt --key alice-mp-pin --query UploadId --output text | tr -d '"')
[ -n "$UPLL" ] || fail "pool-pin upload: initiate failed"
BINDOUT=$("$BIN" bucket set-pool alice-bkt default 2>&1)
echo "$BINDOUT"
echo "$BINDOUT" | grep -q "upload(s) were pinned" || fail "set-pool did not report the open pinned upload: $BINDOUT"
dd if=/dev/urandom of="$WORK/pin-p1" bs=1M count=6 status=none
$AWS s3api upload-part --bucket alice-bkt --key alice-mp-pin --upload-id "$UPLL" --part-number 1 --body "$WORK/pin-p1" >/dev/null || fail "pool-pin upload part failed"
pp=$($PSQL -c "SELECT DISTINCT r.pool FROM archive_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='alice-mp-pin'")
[ "$pp" = vtl ] || fail "part after rebind queued in '$pp', want the PINNED pool vtl"
$AWS s3api abort-multipart-upload --bucket alice-bkt --key alice-mp-pin --upload-id "$UPLL" >/dev/null || fail "pool-pin upload cleanup failed"
"$BIN" bucket set-pool alice-bkt vtl >/dev/null || fail "pool-pin: revert rebind failed"
echo "rebind mid-upload: part kept the pinned pool (vtl); set-pool reports the open upload"

say "suspend / unsuspend"
"$BIN" user suspend alice
if $AWS s3api list-buckets >/dev/null 2>&1; then
  fail "suspended user must be rejected"
fi
"$BIN" user unsuspend alice
$AWS s3api list-buckets >/dev/null || fail "unsuspend did not restore access"

say "key rotation (multiple keys per user)"
kout=$("$BIN" key add --uid alice 2>&1)
AK2=$(echo "$kout" | awk '/^access_key:/{print $2}')
SK2=$(echo "$kout" | awk '/^secret_key:/{print $2}')
[ -n "$AK2" ] && [ -n "$SK2" ] || fail "key add printed no keys"
export AWS_ACCESS_KEY_ID="$AK2" AWS_SECRET_ACCESS_KEY="$SK2"
$AWS s3api list-buckets >/dev/null || fail "second key must work"
"$BIN" key rm --access-key "$AK"
if AWS_ACCESS_KEY_ID="$AK" AWS_SECRET_ACCESS_KEY="$SK" $AWS s3api list-buckets >/dev/null 2>&1; then
  fail "removed key must be rejected"
fi

say "admin sees everything"
aout=$("$BIN" user add siteadmin --full-name "Site Admin" --email admin@example.com --admin 2>&1)
ADM_AK=$(echo "$aout" | awk '/^access_key:/{print $2}')
ADM_SK=$(echo "$aout" | awk '/^secret_key:/{print $2}')
export AWS_ACCESS_KEY_ID="$ADM_AK" AWS_SECRET_ACCESS_KEY="$ADM_SK"
$AWS s3api list-buckets --query "Buckets[].Name" --output text | grep -qw vtl || fail "admin must see the system bucket"
$AWS s3api list-objects-v2 --bucket alice-bkt --query "Contents[].Key" --output text | grep -qw alice-hi || fail "admin must see alice's object"
$AWS s3api get-object --bucket vtl --key s3e2e-obj "$WORK/adminget" >/dev/null || fail "admin cross-tenant get failed"
# Control for the multipart-tenancy guard: an admin CAN initiate into
# the system bucket (then cleans up).
AMPID=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-admin-mp --query UploadId --output text | tr -d '"')
[ -n "$AMPID" ] || fail "admin could not initiate multipart into the system bucket"
$AWS s3api abort-multipart-upload --bucket vtl --key s3e2e-admin-mp --upload-id "$AMPID" >/dev/null || true

say "multipart initiation over a taken key 409s cleanly (issue #37)"
# v0 has no overwrite — initiation must state that with S3's conflict
# code, like putObject's 409 for the same key, instead of letting the
# 0011 index (objects_bucket_key_live_uniq) surface as a 500.
if $AWS s3api create-multipart-upload --bucket vtl --key s3e2e-obj >/dev/null 2>&1; then
  fail "initiating multipart over an existing key must be refused"
fi
CRS2=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-obj 2>&1) || true
echo "$CRS2" | grep -q OperationAborted || fail "expected OperationAborted 409 for initiation over a taken key, got: $CRS2"
# The 409 must be reachable honestly: after the collision upload is
# refused, the object that owns the key is untouched and still readable.
$AWS s3api get-object --bucket vtl --key s3e2e-obj "$WORK/ck-out" >/dev/null || fail "collision check damaged the key owner's object"

say "usage accounting: per-user/per-bucket totals, restore bytes, restart, trim"
# Two users, separate buckets: usage must be isolated per user and bucket.
# alice and siteadmin already exist; alice's second key (AK2/SK2) is live.
bout=$("$BIN" user add bob --full-name "Bob Example" --email bob@example.com 2>&1)
B_AK=$(echo "$bout" | awk '/^access_key:/{print $2}')
B_SK=$(echo "$bout" | awk '/^secret_key:/{print $2}')
[ -n "$B_AK" ] && [ -n "$B_SK" ] || fail "usage: user add bob printed no keys"
dd if=/dev/urandom of="$WORK/ua" bs=1000 count=1 status=none
dd if=/dev/urandom of="$WORK/ub" bs=2000 count=1 status=none
AWS_ACCESS_KEY_ID="$AK2" AWS_SECRET_ACCESS_KEY="$SK2" $AWS s3api create-bucket --bucket usage-alice-bkt >/dev/null || fail "usage: alice create-bucket"
AWS_ACCESS_KEY_ID="$AK2" AWS_SECRET_ACCESS_KEY="$SK2" $AWS s3api put-object --bucket usage-alice-bkt --key a --body "$WORK/ua" >/dev/null || fail "usage: alice put"
AWS_ACCESS_KEY_ID="$AK2" AWS_SECRET_ACCESS_KEY="$SK2" $AWS s3api get-object --bucket usage-alice-bkt --key a "$WORK/ua-get" >/dev/null || fail "usage: alice get"
AWS_ACCESS_KEY_ID="$AK2" AWS_SECRET_ACCESS_KEY="$SK2" $AWS s3api head-object --bucket usage-alice-bkt --key a >/dev/null || fail "usage: alice head"
if AWS_ACCESS_KEY_ID="$AK2" AWS_SECRET_ACCESS_KEY="$SK2" $AWS s3api get-object --bucket usage-alice-bkt --key missing "$WORK/ua-missing" >/dev/null 2>&1; then
  fail "usage: missing object should fail"
fi
AWS_ACCESS_KEY_ID="$B_AK" AWS_SECRET_ACCESS_KEY="$B_SK" $AWS s3api create-bucket --bucket usage-bob-bkt >/dev/null || fail "usage: bob create-bucket"
AWS_ACCESS_KEY_ID="$B_AK" AWS_SECRET_ACCESS_KEY="$B_SK" $AWS s3api put-object --bucket usage-bob-bkt --key b --body "$WORK/ub" >/dev/null || fail "usage: bob put"
AWS_ACCESS_KEY_ID="$B_AK" AWS_SECRET_ACCESS_KEY="$B_SK" $AWS s3api get-object --bucket usage-bob-bkt --key b "$WORK/ub-get" >/dev/null || fail "usage: bob get"
"$BIN" worker >/dev/null || fail "usage: worker archive"
# A GLACIER GET is a failed op and must not add bytes_sent.
if AWS_ACCESS_KEY_ID="$AK2" AWS_SECRET_ACCESS_KEY="$SK2" $AWS s3api get-object --bucket usage-alice-bkt --key a "$WORK/ua-early" >/dev/null 2>&1; then
  fail "usage: GLACIER GET before restore should fail"
fi
AWS_ACCESS_KEY_ID="$AK2" AWS_SECRET_ACCESS_KEY="$SK2" $AWS s3api restore-object --bucket usage-alice-bkt --key a --restore-request Days=1 >/dev/null || fail "usage: alice restore"
"$BIN" worker >/dev/null || fail "usage: worker restore"
# Two downloads of one restore: bytes_sent twice, bytes_restored once.
for n in 1 2; do
  AWS_ACCESS_KEY_ID="$AK2" AWS_SECRET_ACCESS_KEY="$SK2" $AWS s3api get-object --bucket usage-alice-bkt --key a "$WORK/ua-restored-$n" >/dev/null || fail "usage: restored get $n"
  cmp "$WORK/ua" "$WORK/ua-restored-$n" || fail "usage: restored bytes $n"
done
# Graceful restart flushes the S3 memory buffer; usage must survive it.
kill -TERM "$SRV_PID"
wait "$SRV_PID" 2>/dev/null || true
"$BIN" s3 "$S3L" >"$WORK/srv-usage.log" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 50); do curl -s -o /dev/null "http://$S3L/" && break; sleep 0.1; done
START=$(date -u -d '1 hour ago' +%Y-%m-%dT%H:00:00Z)
END=$(date -u -d '1 hour' +%Y-%m-%dT%H:00:00Z)
"$BIN" usage show --uid alice --bucket usage-alice-bkt --start-date "$START" --end-date "$END" > "$WORK/usage-alice.json"
"$BIN" usage show --uid bob --bucket usage-bob-bkt --start-date "$START" --end-date "$END" > "$WORK/usage-bob.json"
python3 - "$WORK/usage-alice.json" "$WORK/usage-bob.json" <<'PY' || fail "usage JSON assertions"
import json, sys
a = json.load(open(sys.argv[1]))
b = json.load(open(sys.argv[2]))
assert a["entries"] and b["entries"], (a, b)
assert all(e["user"] == "alice" and e["bucket"] == "usage-alice-bkt" for e in a["entries"]), a
assert all(e["user"] == "bob" and e["bucket"] == "usage-bob-bkt" for e in b["entries"]), b
ca = {c["category"]: c for e in a["entries"] for c in e["categories"]}
cb = {c["category"]: c for e in b["entries"] for c in e["categories"]}
assert ca["put_obj"]["bytes_received"] == 1000, ca
assert ca["put_obj"]["ops"] == 1 and ca["put_obj"]["successful_ops"] == 1, ca
# 1 STANDARD GET, 1 GLACIER 403, 1 missing 404, 2 restored GETs.
assert ca["get_obj"]["ops"] == 5, ca
assert ca["get_obj"]["successful_ops"] == 3, ca
assert ca["get_obj"]["bytes_sent"] == 3000, ca
assert ca["head_obj"]["ops"] == 1, ca
assert ca["restore_obj"]["restore_requests"] == 1, ca
assert ca["restore_obj"]["restore_successful"] == 1, ca
assert ca["restore_obj"]["bytes_restored"] == 1000, ca
assert ca["archive"]["bytes_archived"] == 1000, ca
assert cb["put_obj"]["bytes_received"] == 2000, cb
assert cb["get_obj"]["bytes_sent"] == 2000, cb
assert cb["archive"]["bytes_archived"] == 2000, cb
# Summary total equals the sum of the returned entries' counters.
fields = ("bytes_received","bytes_sent","bytes_restored","bytes_archived",
          "restore_requests","restore_successful","restore_failed","ops","successful_ops")
for report in (a, b):
    cats = [c for e in report["entries"] for c in e["categories"]]
    for f in fields:
        assert report["summary"]["total"][f] == sum(c[f] for c in cats), (f, report)
assert a["summary"]["total"]["storage_bytes"] == 1000, a
assert a["summary"]["total"]["object_count"] == 1, a
assert a["summary"]["total"]["storage_byte_hours"] >= 0, a
print("usage totals OK")
PY
"$BIN" usage trim --uid bob --bucket usage-bob-bkt --start-date "$START" --end-date "$END" >/dev/null
"$BIN" usage show --uid bob --bucket usage-bob-bkt --start-date "$START" --end-date "$END" > "$WORK/usage-bob-trimmed.json"
"$BIN" usage show --uid alice --bucket usage-alice-bkt --start-date "$START" --end-date "$END" > "$WORK/usage-alice-after.json"
python3 - "$WORK/usage-bob-trimmed.json" "$WORK/usage-alice-after.json" <<'PY' || fail "usage trim assertions"
import json, sys
b = json.load(open(sys.argv[1]))
a = json.load(open(sys.argv[2]))
assert b["entries"] == [] and b["summary"]["total"]["ops"] == 0, b
assert a["entries"] and a["summary"]["total"]["bytes_received"] == 1000, a
print("usage trim OK")
PY
# billing=false: neither the S3 endpoint nor the worker writes rollups.
kill -TERM "$SRV_PID"
wait "$SRV_PID" 2>/dev/null || true
TAPEBERG_BILLING=false "$BIN" s3 "$S3L" >"$WORK/srv-billing-off.log" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 50); do curl -s -o /dev/null "http://$S3L/" && break; sleep 0.1; done
AWS_ACCESS_KEY_ID="$B_AK" AWS_SECRET_ACCESS_KEY="$B_SK" $AWS s3api create-bucket --bucket usage-off-bkt >/dev/null || fail "billing-off: create bucket"
AWS_ACCESS_KEY_ID="$B_AK" AWS_SECRET_ACCESS_KEY="$B_SK" $AWS s3api put-object --bucket usage-off-bkt --key off --body "$WORK/ub" >/dev/null || fail "billing-off: put"
TAPEBERG_BILLING=false "$BIN" worker >/dev/null || fail "billing-off: worker"
kill -TERM "$SRV_PID"
wait "$SRV_PID" 2>/dev/null || true
"$BIN" s3 "$S3L" >"$WORK/srv-usage-final.log" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 50); do curl -s -o /dev/null "http://$S3L/" && break; sleep 0.1; done
"$BIN" usage show --bucket usage-off-bkt --start-date "$START" --end-date "$END" > "$WORK/usage-off.json"
python3 - "$WORK/usage-off.json" <<'PY' || fail "billing-off assertions"
import json, sys
r = json.load(open(sys.argv[1]))
assert r["entries"] == [] and r["summary"]["total"]["ops"] == 0, r
print("billing=false OK")
PY
"$BIN" user rm bob
export AWS_ACCESS_KEY_ID="$ADM_AK" AWS_SECRET_ACCESS_KEY="$ADM_SK"
echo "usage accounting: isolated totals, restore bytes, restart persistence, trim, billing toggle"

say "user rm; static key returns"
"$BIN" user rm alice
"$BIN" user rm siteadmin
export AWS_ACCESS_KEY_ID="$TAPEBERG_S3_KEY" AWS_SECRET_ACCESS_KEY="$TAPEBERG_S3_SECRET"
$AWS s3api list-buckets >/dev/null || fail "static env key must work again once no users exist"

say "delete: tombstone semantics (S3 DeleteObject + multipart)"
# Repack regression setup (issue #29): three objects on ONE tape, then
# one is deleted so the tape crosses the repack threshold with TWO live
# files. Co-locating by upload order races against whatever capacity
# earlier sections left, so instead make pickTape do it: inflate every
# other tape's written_bytes past its capacity for one worker pass —
# pickTape requires written_bytes + size <= capacity_bytes, so the only
# eligible target is a fresh tape. The chosen tape is physically blank
# (the suite erases all VTL media at startup), so the drive's file
# positions and the catalog agree, and the inflation is undone exactly.
# Flush any unrelated pending archives from earlier sections first: each
# worker pass runs the FULL drain, and leftovers landing on the reserved
# tape would dilute the dead-byte fraction below the threshold (observed:
# two stray objects made it 43% dead instead of 50%). This must happen
# BEFORE the trio's puts — a PUT creates its archive request, so anything
# queued before the inflation pass gets archiving onto the reserved tape.
"$BIN" worker >/dev/null || fail "worker failed draining leftovers"
REPACK_TAPE=$($PSQL -c "SELECT t.barcode FROM tapes t JOIN tape_pools p ON p.id=t.pool_id WHERE p.name='vtl' AND t.state='active' AND t.is_cleaning=false AND t.written_bytes=0 ORDER BY t.barcode LIMIT 1")
[ -n "$REPACK_TAPE" ] || fail "no fresh tape left for the repack fixture"
$PSQL >/dev/null -c "UPDATE tapes SET written_bytes = written_bytes + 100000000000 WHERE pool_id=(SELECT id FROM tape_pools WHERE name='vtl') AND barcode <> '$REPACK_TAPE'" \
  || fail "repack fixture: capacity inflation failed"
dd if=/dev/urandom of="$WORK/del-a" bs=1M count=40 status=none
dd if=/dev/urandom of="$WORK/del-b" bs=1M count=20 status=none
dd if=/dev/urandom of="$WORK/del-c" bs=1M count=20 status=none
$AWS s3api put-object --bucket vtl --key s3e2e-del-a --body "$WORK/del-a" >/dev/null || fail "put del-a failed"
$AWS s3api put-object --bucket vtl --key s3e2e-del-b --body "$WORK/del-b" >/dev/null || fail "put del-b failed"
$AWS s3api put-object --bucket vtl --key s3e2e-del-c --body "$WORK/del-c" >/dev/null || fail "put del-c failed"
# The pass that archives the trio must NOT also repack: with the
# inflation active every other tape _reads_ as 99% dead (100GB written,
# ~0 live) and the repack in the same worker run would "reclaim" them
# — observed marking a dozen blank tapes retired and aborting on false
# checksum mismatches. Threshold 0 disables repack for this invocation;
# the real repack runs later in its own section at the configured 50.
TAPEBERG_REPACK_THRESHOLD=0 "$BIN" worker > "$WORK/trio-worker.log" 2>&1 || fail "worker failed archiving del-a/del-b/del-c"
cat "$WORK/trio-worker.log"
$PSQL >/dev/null -c "UPDATE tapes SET written_bytes = written_bytes - 100000000000 WHERE pool_id=(SELECT id FROM tape_pools WHERE name='vtl') AND barcode <> '$REPACK_TAPE'" \
  || fail "repack fixture: deflation failed"
OLD=$($PSQL -c "SELECT t.barcode FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-del-b'")
[ "$OLD" = "$REPACK_TAPE" ] || fail "repack fixture: del-b on '$OLD', want the reserved tape $REPACK_TAPE"
[ "$($PSQL -c "SELECT count(DISTINCT t.barcode) FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id JOIN objects o ON o.id=tf.object_id WHERE o.key IN ('s3e2e-del-a','s3e2e-del-b','s3e2e-del-c')")" = 1 ] \
  || fail "repack fixture: the trio is not on one tape"
$AWS s3api delete-object --bucket vtl --key s3e2e-del-a || fail "delete-object failed"
$AWS s3api delete-object --bucket vtl --key s3e2e-tar-pipe || fail "multipart delete-object failed"
# Regression: deleting a still-buffered object must remove its cache
# file. softDeleteObject used to RETURNING the post-UPDATE disk_path
# (NULL), so the caller never learned the file to unlink.
$AWS s3api put-object --bucket vtl --key s3e2e-del-buffered --body "$WORK/tarsrc/hello.txt" >/dev/null \
  || fail "put buffered-delete fixture failed"
DP=$($PSQL -c "SELECT disk_path FROM objects WHERE bucket_id=(SELECT id FROM buckets WHERE name='vtl') AND key='s3e2e-del-buffered' AND deleted_at IS NULL")
[ -n "$DP" ] && [ -f "$DP" ] || fail "buffered-delete fixture has no cache file"
$AWS s3api delete-object --bucket vtl --key s3e2e-del-buffered >/dev/null || fail "buffered delete-object failed"
[ ! -e "$DP" ] || fail "delete left the buffered cache file behind: $DP"
if $AWS s3api head-object --bucket vtl --key s3e2e-del-a >/dev/null 2>&1; then
  fail "deleted object must 404"
fi
$AWS s3api delete-object --bucket vtl --key s3e2e-del-a || fail "delete must be idempotent (204)"
if $AWS s3api get-object --bucket vtl --key s3e2e-tar-pipe "$WORK/dead-mp" >/dev/null 2>&1; then
  fail "deleted multipart object must not be readable"
fi
if $AWS s3api list-objects-v2 --bucket vtl --prefix s3e2e-del --query "Contents[].Key" --output text | grep -qw s3e2e-del-a; then
  fail "deleted object must not be listed"
fi
$AWS s3api list-objects-v2 --bucket vtl --prefix s3e2e-del --query "Contents[].Key" --output text | grep -qw s3e2e-del-b || fail "surviving object must still be listed"

say "repack: the year-3 rewrite (>= 50% dead reclaims the tape)"
"$BIN" worker > "$WORK/repack.log" 2>&1 || fail "worker (repack pass) failed"
grep -q "repack" "$WORK/repack.log" || fail "repack did not trigger: $(grep repack "$WORK/repack.log")"
NEW=$($PSQL -c "SELECT t.barcode FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-del-b'")
[ -n "$NEW" ] && [ "$NEW" != "$OLD" ] || fail "del-b should have moved tapes ($OLD -> '$NEW')"
ST=$($PSQL -c "SELECT state FROM tapes WHERE barcode='$OLD'")
[ "$ST" = retired ] || fail "emptied tape should be retired, got $ST"
$AWS s3api restore-object --bucket vtl --key s3e2e-del-b --restore-request Days=1 || fail "restore of repacked object failed"
"$BIN" worker >/dev/null || fail "worker failed restoring repacked object"
$AWS s3api get-object --bucket vtl --key s3e2e-del-b "$WORK/del-b-out" >/dev/null || fail "get of repacked object failed"
cmp "$WORK/del-b" "$WORK/del-b-out" || fail "repacked bytes differ from upload"
# The second live file is the regression: the old loop read it from the
# TARGET tape (still loaded after the first write) and either aborted the
# whole repack as a false SUSPECT or archived the wrong bytes.
NEW_C=$($PSQL -c "SELECT t.barcode FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-del-c'")
[ "$NEW_C" = "$NEW" ] || fail "del-c should have moved with del-b ($OLD -> '$NEW_C', want $NEW) — repack likely aborted on a false SUSPECT"
$AWS s3api restore-object --bucket vtl --key s3e2e-del-c --restore-request Days=1 || fail "restore of second repacked object failed"
"$BIN" worker >/dev/null || fail "worker failed restoring second repacked object"
$AWS s3api get-object --bucket vtl --key s3e2e-del-c "$WORK/del-c-out" >/dev/null || fail "get of second repacked object failed"
cmp "$WORK/del-c" "$WORK/del-c-out" || fail "second repacked object's bytes differ from upload"

say "erasure coding: RAIT 2+1 stripe across three tapes, three drives"
"$BIN" pool set vtl --ec-k 2 --ec-m 1 || fail "pool set --ec-k/--ec-m failed"
dd if=/dev/urandom of="$WORK/ec-src" bs=1M count=12 status=none
$AWS s3api put-object --bucket vtl --key s3e2e-ec --body "$WORK/ec-src" >/dev/null || fail "put ec object failed"
"$BIN" worker > "$WORK/ec.log" 2>&1 || fail "worker failed striping the EC object"
grep -q "RAIT 2+1" "$WORK/ec.log" || fail "worker did not RAIT-stripe: $(tail -2 "$WORK/ec.log")"
[ "$($PSQL -c "SELECT ec_k FROM objects WHERE key='s3e2e-ec'")" = 2 ] || fail "object did not freeze the EC policy"
NTAPES=$($PSQL -c "SELECT count(DISTINCT tf.tape_id) FROM tape_files tf JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-ec'")
[ "$NTAPES" = 3 ] || fail "shards must sit on 3 distinct tapes, got $NTAPES"
[ "$($PSQL -c "SELECT count(*) FROM object_shards os JOIN objects o ON o.id=os.object_id WHERE o.key='s3e2e-ec'")" = 3 ] || fail "expected 3 shard verifiers"
$AWS s3api restore-object --bucket vtl --key s3e2e-ec --restore-request Days=1 || fail "restore of EC object failed"
"$BIN" worker >/dev/null || fail "worker failed restoring the EC object"
$AWS s3api get-object --bucket vtl --key s3e2e-ec "$WORK/ec-out" >/dev/null || fail "get of EC object failed"
cmp "$WORK/ec-src" "$WORK/ec-out" || fail "EC round-trip bytes differ"

say "RAIT degrades: one tape lost, parity rebuilds the bytes"
LOST=$($PSQL -c "SELECT t.barcode FROM tape_files tf JOIN tapes t ON t.id=tf.tape_id JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-ec' AND tf.shard_number=0")
[ -n "$LOST" ] || fail "no shard-0 placement found"
# The tape is GONE: state lost, placement rows gone.
$PSQL -c "UPDATE tapes SET state='lost' WHERE barcode='$LOST'; DELETE FROM tape_files WHERE tape_id=(SELECT id FROM tapes WHERE barcode='$LOST');"
# Object back to tape-only, then restore from the surviving shards.
rm -f "$TAPEBERG_BUFFER/s3e2e-ec"
$PSQL -c "UPDATE objects SET storage_class='GLACIER', disk_path=NULL WHERE key='s3e2e-ec'; UPDATE retrieve_requests SET state='expired' WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-ec');" >/dev/null
$AWS s3api restore-object --bucket vtl --key s3e2e-ec --restore-request Days=1 || fail "restore request after tape loss failed"
"$BIN" worker > "$WORK/ec2.log" 2>&1 || fail "worker failed degraded restore"
grep -q "RAIT" "$WORK/ec2.log" || fail "degraded restore did not run the EC path: $(tail -2 "$WORK/ec2.log")"
$AWS s3api get-object --bucket vtl --key s3e2e-ec "$WORK/ec-out2" >/dev/null || fail "get after tape loss failed"
cmp "$WORK/ec-src" "$WORK/ec-out2" || fail "degraded EC bytes differ — parity reconstruction broken"

say "erasure coding: single drive (no TAPEBERG_DRIVES) must still stripe across 3 tapes"
# Issue #30: the sequential path loaded all three shard tapes in a row
# through ONE drive (each load ejecting the previous), then wrote every
# shard to the last-loaded tape. The catalog looked correct — 3 distinct
# tapes, 3 verifiers — but only one tape physically held bytes.
dd if=/dev/urandom of="$WORK/ec-src2" bs=1M count=12 status=none
$AWS s3api put-object --bucket vtl --key s3e2e-ec-single --body "$WORK/ec-src2" >/dev/null || fail "put single-drive EC object failed"
TAPEBERG_DRIVES= "$BIN" worker > "$WORK/ec-single.log" 2>&1 || fail "single-drive worker failed striping the EC object"
grep -q "RAIT 2+1" "$WORK/ec-single.log" || fail "single-drive archive did not run the EC path: $(tail -2 "$WORK/ec-single.log")"
NTAPES=$($PSQL -c "SELECT count(DISTINCT tf.tape_id) FROM tape_files tf JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-ec-single'")
[ "$NTAPES" = 3 ] || fail "single-drive shards must sit on 3 distinct tapes, got $NTAPES"
# The catalog looking right is not the point — the PHYSICS is. Restoring
# proves each claimed placement really holds its shard: on the old code
# only the last-loaded tape had bytes, so this read fails its sha check
# and the restore ends failed.
$AWS s3api restore-object --bucket vtl --key s3e2e-ec-single --restore-request Days=1 || fail "single-drive EC restore request failed"
"$BIN" worker > "$WORK/ec-single-restore.log" 2>&1 || fail "worker failed single-drive EC restore"
RSTATE=$($PSQL -c "SELECT state FROM retrieve_requests WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-ec-single') ORDER BY id DESC LIMIT 1")
[ "$RSTATE" = restored ] || fail "single-drive EC restore ended '$RSTATE': $($PSQL -c "SELECT left(COALESCE(error,''),200) FROM retrieve_requests WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-ec-single') ORDER BY id DESC LIMIT 1")"
$AWS s3api get-object --bucket vtl --key s3e2e-ec-single "$WORK/ec-single-out" >/dev/null || fail "get of single-drive EC object failed"
cmp "$WORK/ec-src2" "$WORK/ec-single-out" || fail "single-drive EC round-trip bytes differ"
echo "single-drive EC: 3 distinct tapes, restore verifies every shard's sha"

say "RAIT 2+2 on three drives: shards cycle through DTEs without per-batch unloads (issue #106)"
# Four shards, three drives: the fourth shard must cycle into a DTE that
# already holds a different tape. With occupancy managed per DTE that is
# ONE eviction; the old code unloaded the whole batch after every round
# and reloaded tapes it had just ejected.
"$BIN" pool set vtl --ec-k 2 --ec-m 2 || fail "pool set 2+2 failed"
dd if=/dev/urandom of="$WORK/ec22-src" bs=1M count=12 status=none
$AWS s3api put-object --bucket vtl --key s3e2e-ec22 --body "$WORK/ec22-src" >/dev/null || fail "put 2+2 object failed"
REAL_MTX=$(command -v mtx)
mkdir -p "$WORK/bin"
cat > "$WORK/bin/mtx" <<'EOF'
#!/bin/sh
echo "$*" >> "$MTX_LOG"
exec "$REAL_MTX" "$@"
EOF
chmod +x "$WORK/bin/mtx"
export MTX_LOG="$WORK/mtx-ec22.log" REAL_MTX
: > "$MTX_LOG"
PATH="$WORK/bin:$PATH" "$BIN" worker > "$WORK/ec22.log" 2>&1 || fail "worker failed striping the 2+2 object"
grep -q "RAIT 2+2" "$WORK/ec22.log" || fail "worker did not RAIT-stripe 2+2: $(tail -2 "$WORK/ec22.log")"
NTAPES=$($PSQL -c "SELECT count(DISTINCT tf.tape_id) FROM tape_files tf JOIN objects o ON o.id=tf.object_id WHERE o.key='s3e2e-ec22'")
[ "$NTAPES" = 4 ] || fail "2+2 shards must sit on 4 distinct tapes, got $NTAPES"
[ "$($PSQL -c "SELECT count(*) FROM object_shards os JOIN objects o ON o.id=os.object_id WHERE o.key='s3e2e-ec22'")" = 4 ] || fail "expected 4 shard verifiers"
UNLOADS=$(grep -c ' unload' "$MTX_LOG" || true)
[ "$UNLOADS" = 4 ] || fail "2+2 stripe did $UNLOADS unloads, want exactly 4 (1 DTE eviction for the cycling shard + 3 end-of-pass releases) — per-batch unload churn is back (issue #106)"
# The pass must leave no tape in a drive: releases happen on success too.
for d in 0 1 2; do
  mtx -f "$CHANGER_DEV" status | grep -q "Data Transfer Element $d:Empty" \
    || fail "DTE $d still holds a tape after the 2+2 pass — the end-of-pass release leaked (issue #106)"
done
$AWS s3api restore-object --bucket vtl --key s3e2e-ec22 --restore-request Days=1 || fail "restore of 2+2 object failed"
"$BIN" worker >/dev/null || fail "worker failed restoring the 2+2 object"
$AWS s3api get-object --bucket vtl --key s3e2e-ec22 "$WORK/ec22-out" >/dev/null || fail "get of 2+2 object failed"
cmp "$WORK/ec22-src" "$WORK/ec22-out" || fail "2+2 round-trip bytes differ"
"$BIN" pool set vtl --ec-k 2 --ec-m 1 >/dev/null || fail "reset the pool's EC policy to 2+1"
echo "RAIT 2+2: 4 shards cycled over 3 drives in $UNLOADS unloads, drives released, restore byte-identical"

say "no tape fits: archives wait for media instead of failing (issue #40)"
# Inflate EVERY tape past capacity: pickTape has no eligible target.
# Archives must WAIT (request stays pending, worker exits 0) — the old
# code failed the request permanently, which strands multipart
# completions and only a manual SQL can undo. Repack is disabled for
# this pass: inflated tapes read as 99% dead (see the repack fixture).
dd if=/dev/urandom of="$WORK/wait-src" bs=1M count=1 status=none
$AWS s3api put-object --bucket vtl --key s3e2e-wait-obj --body "$WORK/wait-src" >/dev/null || fail "put wait-obj failed"
$PSQL >/dev/null -c "UPDATE tapes SET written_bytes = written_bytes + 100000000000 WHERE pool_id=(SELECT id FROM tape_pools WHERE name='vtl')" \
  || fail "no-media fixture: inflation failed"
TAPEBERG_REPACK_THRESHOLD=0 "$BIN" worker > "$WORK/wait-worker.log" 2>&1 \
  || fail "worker must not die when the pool is out of tape space: $(tail -2 "$WORK/wait-worker.log")"
grep -q 'wait for media' "$WORK/wait-worker.log" || fail "worker did not report the no-media wait"
WSTATE=$($PSQL -c "SELECT state FROM archive_requests WHERE object_id=(SELECT id FROM objects WHERE key='s3e2e-wait-obj') ORDER BY id DESC LIMIT 1")
[ "$WSTATE" = pending ] || fail "no-media archive must stay pending, got '$WSTATE'"
$PSQL >/dev/null -c "UPDATE tapes SET written_bytes = written_bytes - 100000000000 WHERE pool_id=(SELECT id FROM tape_pools WHERE name='vtl')" \
  || fail "no-media fixture: deflation failed"

say "EC multipart: re-uploading a part must reset its shard verifiers (issue #34)"
# Two-part multipart in the EC pool, both parts archived to tape, then
# part 1 RE-uploaded with different bytes and re-archived. insertPart's
# old path cleaned the part's queue and tape rows but NOT object_shards:
# the new stripe's verifiers lost their ON CONFLICT to the first
# upload's, and ecRestorePart then rejected every shard of part 1 —
# the completed object permanently unrestorable.
dd if=/dev/urandom of="$WORK/ecp1" bs=1M count=6 status=none
dd if=/dev/urandom of="$WORK/ecp2" bs=1M count=6 status=none
UPEC=$($AWS s3api create-multipart-upload --bucket vtl --key s3e2e-ec-mpu --query UploadId --output text | tr -d '"')
[ -n "$UPEC" ] || fail "EC multipart: initiate failed"
$AWS s3api upload-part --bucket vtl --key s3e2e-ec-mpu --upload-id "$UPEC" --part-number 1 --body "$WORK/ecp1" >/dev/null || fail "EC multipart: part 1 failed"
$AWS s3api upload-part --bucket vtl --key s3e2e-ec-mpu --upload-id "$UPEC" --part-number 2 --body "$WORK/ecp2" >/dev/null || fail "EC multipart: part 2 failed"
"$BIN" worker >/dev/null || fail "worker failed archiving EC multipart parts"
NSH=$($PSQL -c "SELECT count(*) FROM object_shards s JOIN objects o ON o.id=s.object_id WHERE o.key='s3e2e-ec-mpu'")
[ "$NSH" = 6 ] || fail "expected 6 EC verifier rows for 2 parts, got $NSH"
dd if=/dev/urandom of="$WORK/ecp1b" bs=1M count=6 status=none
$AWS s3api upload-part --bucket vtl --key s3e2e-ec-mpu --upload-id "$UPEC" --part-number 1 --body "$WORK/ecp1b" >/dev/null || fail "EC multipart: part 1 re-upload failed"
"$BIN" worker >/dev/null || fail "worker failed re-archiving the re-uploaded part"
# The re-upload dropped the old verifier rows and re-queued — exactly
# one verifier set for part 1 must exist now, and it must be the NEW
# bytes' (on the old code the stale shas won the ON CONFLICT race).
NSH=$($PSQL -c "SELECT count(*) FROM object_shards s JOIN objects o ON o.id=s.object_id WHERE o.key='s3e2e-ec-mpu' AND s.part_number=1")
[ "$NSH" = 3 ] || fail "part 1 verifier rows after re-upload: $NSH, want exactly 3"
E1B=$($AWS s3api list-parts --bucket vtl --key s3e2e-ec-mpu --upload-id "$UPEC" --query "Parts[?PartNumber==\`1\`].ETag" --output text | tr -d '"')
E2=$($AWS s3api list-parts --bucket vtl --key s3e2e-ec-mpu --upload-id "$UPEC" --query "Parts[?PartNumber==\`2\`].ETag" --output text | tr -d '"')
$AWS s3api complete-multipart-upload --bucket vtl --key s3e2e-ec-mpu --upload-id "$UPEC" --multipart-upload "Parts=[{ETag=$E1B,PartNumber=1},{ETag=$E2,PartNumber=2}]" >/dev/null || fail "EC multipart complete failed"
$AWS s3api restore-object --bucket vtl --key s3e2e-ec-mpu --restore-request Days=1 >/dev/null || fail "EC multipart restore request failed"
"$BIN" worker >/dev/null || fail "worker failed the EC multipart restore"
RSTATE=$($PSQL -c "SELECT state || ': ' || COALESCE(error,'') FROM retrieve_requests r JOIN objects o ON o.id=r.object_id WHERE o.key='s3e2e-ec-mpu' ORDER BY r.id DESC LIMIT 1")
[ "${RSTATE%%:*}" = restored ] || fail "EC multipart restore ended '$RSTATE'"
$AWS s3api get-object --bucket vtl --key s3e2e-ec-mpu "$WORK/ecmpu-out" >/dev/null || fail "get of EC multipart object failed"
cat "$WORK/ecp1b" "$WORK/ecp2" > "$WORK/ecmpu-want"
cmp "$WORK/ecmpu-want" "$WORK/ecmpu-out" || fail "EC multipart after part re-upload restores WRONG bytes — stale shard verifiers survived (issue #34)"
echo "re-uploaded EC part: verifiers reset, restore byte-identical"

say "PUT fail-fast: existing key must 409 on the headers, not after the body (issue #59)"
# Fixture isolation: a fresh key, created and used ONLY by this section
# (earlier sections mutate dir/sub/file.txt — tombstone + user-rm).
echo pair-content > "$WORK/pair-tiny"
$AWS s3api put-object --bucket s3e2e-keys --key failfast/pair.txt --body "$WORK/pair-tiny" >/dev/null || fail "fail-fast: failed to create the key"
# Slow re-PUT of the SAME key: a 40MB file paced by curl itself
# (--limit-rate, ~28s to send; no feeder pipe to clean up), so the
# NEW code answers 409 long before the body can finish. OLD code
# drained the body before answering, so --max-time 12 fires first and
# no 409 can arrive in time (expect100: the server either 409s now or
# 100-continues us into the drain).
dd if=/dev/zero of="$WORK/pair-big" bs=1M count=40 status=none
CODE59=$("${SIGCURL[@]}" --max-time 12 -H 'Expect: 100-continue' --limit-rate 1500000 -o /dev/null -w '%{http_code}' -X PUT -T "$WORK/pair-big" "http://$S3L/s3e2e-keys/failfast/pair.txt") || true
echo "marker: slow-body PUT returned '$CODE59'" >&2
[ "$CODE59" = 409 ] || fail "fail-fast PUT over an existing key: HTTP ${CODE59:-none}, want 409 while the ~28s paced body was still uploading (old code drained the body first)"
# The surviving object must be untouched by the rejected upload.
$AWS s3api get-object --bucket s3e2e-keys --key failfast/pair.txt "$WORK/pair-out" >/dev/null || fail "fail-fast: get of the surviving object failed"
cmp -s "$WORK/pair-out" "$WORK/pair-tiny" || fail "slow-body PUT over an existing key clobbered the object's bytes"
rm -f "$WORK/pair-tiny" "$WORK/pair-out" "$WORK/pair-big"
echo "fail-fast 409 on existing key: answered during body upload, object untouched"

say "list: pagination, delimiter roll-up, prefix escaping (issue #64)"
# Deterministic tree in a fresh namespace. pct%_x vs pctAXx: with the
# LIKE-metacharacter bug, a prefix query for the literal 'pct%_x' also
# matched 'pctAXx' (% = any run, _ = one char).
printf 'ls-body' > "$WORK/pair-tiny"
for k in 'ls/a.txt' 'ls/aa1.txt' 'ls/dir1/x' 'ls/dir1/y' 'ls/dir1/sub/deep' \
         'ls/dir2/z' 'ls/dir2/' 'ls/pct%_x' 'ls/pctAXx' 'ls/zz_last'; do
  $AWS s3api put-object --bucket s3e2e-keys --key "$k" --body "$WORK/pair-tiny" >/dev/null \
    || fail "list tree: put $k"
done
# Recursive V2: every object key is present, walk terminates.
REK=$($AWS s3api list-objects-v2 --bucket s3e2e-keys --prefix 'ls/' --query 'Contents[].Key' --output text)
for k in 'ls/a.txt' 'ls/dir1/sub/deep' 'ls/pct%_x' 'ls/pctAXx' 'ls/zz_last' 'ls/dir2/'; do
  ok=0
  for w in $REK; do [ "$w" = "$k" ] && ok=1; done
  [ "$ok" = 1 ] || fail "recursive list missing key '$k' (got: $REK)"
done
[ "$(echo $REK | wc -w)" = 10 ] || fail "recursive list should show exactly 10 keys, got: $REK"
# Delimiter walk with max-keys=2: groups count once; walk terminates;
# union covers a.txt, aa1.txt, dir1/, dir2/, pct%_x, pctAXx, zz_last.
tot=0; tok=""; seen=""
for _ in $(seq 1 12); do
  if [ -n "$tok" ]; then
    R=$($AWS s3api list-objects-v2 --bucket s3e2e-keys --prefix 'ls/' --delimiter / --max-keys 2 --continuation-token "$tok")
  else
    R=$($AWS s3api list-objects-v2 --bucket s3e2e-keys --prefix 'ls/' --delimiter / --max-keys 2)
  fi
  N=$(echo "$R" | jq '.Contents | length')
  P=$(echo "$R" | jq '.CommonPrefixes // [] | length')
  tot=$((tot + N + P)); pages=$_
  seen="$seen$(echo "$R" | jq -r '[(.Contents // [])[].Key, (.CommonPrefixes // [])[].Prefix] | join(" ")') "
  T=$(echo "$R" | jq -r '.IsTruncated')
  tok=$(echo "$R" | jq -r '.NextContinuationToken // ""')
  [ "$T" = true ] && [ -n "$tok" ] || break
done
[ "$tot" = 7 ] || fail "delimiter walk: counted $tot entries across $pages pages, want 7"
for e in 'ls/a.txt' 'ls/aa1.txt' 'ls/dir1/' 'ls/dir2/' 'ls/pct%_x' 'ls/pctAXx' 'ls/zz_last'; do
  ok=0
  for w in $seen; do [ "$w" = "$e" ] && ok=1; done
  [ "$ok" = 1 ] || fail "delimiter walk missing entry '$e' (seen: $seen)"
done
# Escaping: a literal prefix 'ls/pct%_x' matches ONLY that key.
PCT=$($AWS s3api list-objects-v2 --bucket s3e2e-keys --prefix 'ls/pct%_x' --query 'length(Contents)' --output text)
[ "$PCT" = 1 ] || fail "prefix 'ls/pct%%_x' matched $PCT keys, want 1 (LIKE escaping broke: pctAXx leaked in?)"
# V1 (s3cmd's dialect): truncation + NextMarker + resumable pages.
V1=$($AWS s3api list-objects --bucket s3e2e-keys --prefix 'ls/' --max-keys 3)
VT=$(echo "$V1" | jq -r '.IsTruncated'); VM=$(echo "$V1" | jq -r '.NextMarker // ""')
[ "$VT" = true ] && [ -n "$VM" ] || fail "V1 list: IsTruncated=$VT NextMarker='$VM', want true + a marker"
V2K=$(echo "$V1" | jq -r '.Contents[0].Key')
V1B=$($AWS s3api list-objects --bucket s3e2e-keys --prefix 'ls/' --max-keys 3 --marker "$VM")
V2K2=$(echo "$V1B" | jq -r '.Contents[0].Key')
[ -n "$V2K2" ] && [ "$V2K2" != "$V2K" ] || fail "V1 --marker resumption did not advance past page 1 ($V2K2)"
echo "list: walk + rollup + escaping + V1 resumption verified"

say "raw %2F wire keys: encoded-slash == slashed key, SigV4 over the raw path (issue #65)"
# RAW-%2F-on-the-wire via the minimal signer — awscli can't produce
# this shape (it double-escapes the %), but S3 decodes %2F to a slash,
# so PUT via the encoded form must land as a slashed key readable both
# ways, exactly once.
printf 'raw-slash-payload' > "$WORK/raw65"
python3 "$ROOT/test/sigv4raw.py" --endpoint "http://$S3L" --bucket s3e2e-keys \
  --key 'raw65%2Fa%2Fb.txt' --method PUT --file "$WORK/raw65" --access "$TAPEBERG_S3_KEY" --secret "$TAPEBERG_S3_SECRET" \
  > "$WORK/raw65-put.json" || fail "raw sigv4raw PUT failed: $(cat "$WORK/raw65-put.json") — SigV4 must verify over the path exactly as the client sent it"
$AWS s3api get-object --bucket s3e2e-keys --key 'raw65/a/b.txt' "$WORK/raw65-out" >/dev/null \
  || fail "raw %2F PUT did not land under the slashed key"
cmp -s "$WORK/raw65-out" "$WORK/raw65" || fail "raw %2F round-trip bytes differ"
NK=$($AWS s3api list-objects-v2 --bucket s3e2e-keys --prefix 'raw65/' --query 'length(Contents)' --output text)
[ "$NK" = 1 ] || fail "raw %%2F created $NK objects under raw65/, want exactly 1"
echo "raw %2F: encoded-form PUT lands as one slashed key, readable both forms"

say "limbo placeholders: clean 409s (no pq text), DELETE un-bricks the key (issue #63)"
$AWS s3api create-multipart-upload --bucket s3e2e-keys --key 'limbo63/x.tar' >/dev/null 2>&1 \
  || fail "limbo: initial multipart initiate failed"
# A second initiate on the abandoned placeholder must be a clean 409 —
# the old code surfaced the raw pq unique-constraint error as a 500.
OUT=$($AWS s3api create-multipart-upload --bucket s3e2e-keys --key 'limbo63/x.tar' 2>&1 || true)
[ -n "$OUT" ] || fail "limbo: second initiate output empty"
echo "$OUT" | grep -q 'OperationAborted' || fail "limbo: second initiate must be 409 OperationAborted, got: $OUT"
if echo "$OUT" | grep -qi 'pq:'; then fail "limbo: driver text leaked to the client: $OUT"; fi
# putObject on the same limbo key: 409 with the recovery hint.
OUT=$($AWS s3api put-object --bucket s3e2e-keys --key 'limbo63/x.tar' --body "$WORK/raw65" 2>&1 || true)
echo "$OUT" | grep -q 'OperationAborted' || fail "limbo: put on limbo key must be 409 OperationAborted, got: $OUT"
# THE recovery path: DELETE the key aborts the stranded upload and the
# key becomes uploadable again (old code: 404 — stuck until the TTL sweep).
$AWS s3api delete-object --bucket s3e2e-keys --key 'limbo63/x.tar' >/dev/null 2>&1 \
  || fail "limbo: DELETE on a placeholder-only key must abort the stranded upload, not 404"
UP=$($AWS s3api create-multipart-upload --bucket s3e2e-keys --key 'limbo63/x.tar' --query 'UploadId' --output text)
[ -n "$UP" ] || fail "limbo: key still un-uploadable after DELETE"
$AWS s3api abort-multipart-upload --bucket s3e2e-keys --key 'limbo63/x.tar' --upload-id "$UP" >/dev/null 2>&1 \
  || fail "limbo: abort of the fresh upload failed"
$AWS s3api put-object --bucket s3e2e-keys --key 'limbo63/x.tar' --body "$WORK/raw65" >/dev/null 2>&1 \
  || fail "limbo: put after clearing the placeholder must succeed (key is un-bricked)"
$AWS s3api delete-object --bucket s3e2e-keys --key 'limbo63/x.tar' >/dev/null 2>&1 \
  || fail "limbo: cleanup delete failed"
echo "limbo: 409-not-500 initiates, no driver text, DELETE clears the limbo, key re-uploadable"

kill $SRV_PID 2>/dev/null || true
SRV_PID=""
printf '\nS3 E2E PASS — Glacier wire contract verified via awscli\n'
