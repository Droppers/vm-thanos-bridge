#!/usr/bin/env bash
# Proves that bridge-built blocks survive the full Thanos lifecycle:
# 2h blocks -> compaction (8h, 2d) -> 5m downsampling, plus bucket verify.
#
# 1. synthetic data for DAYS days into a scratch vmsingle
# 2. one 2h block per window via `vm-thanos-bridge build-block`, uploaded to a scratch Azurite
# 3. a one-shot Thanos v0.42.5 compactor (strict: halts on error)
# 4. bucket inspect + verify, and a sample-count check
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .e2e
exec > >(tee .e2e/result.txt) 2>&1

SERIES=${SERIES:-20000}
DAYS=${DAYS:-3}
WORK=$(mktemp -d .e2e/compaction.XXXXXXXX)
NET="vmbridge-${WORK##*.}"
VM="$NET-vm"
AZURITE="$NET-azurite"
COMPACTOR="$NET-compactor"
cleanup() {
  local status=$?
  if (( status != 0 )); then
    docker logs --tail 50 "$VM" >&2 || true
    docker logs --tail 50 "$AZURITE" >&2 || true
  fi
  docker rm -fv "$VM" "$AZURITE" "$COMPACTOR" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf -- "$WORK"
}
trap cleanup EXIT

docker network create "$NET" >/dev/null
docker run -d --name "$AZURITE" --network "$NET" -p 127.0.0.1::10000 mcr.microsoft.com/azure-storage/azurite:3.38.0 \
  azurite-blob --blobHost 0.0.0.0 --loose --skipApiVersionCheck --disableProductStyleUrl >/dev/null
docker run -d --name "$VM" --network "$NET" -p 127.0.0.1::8428 victoriametrics/victoria-metrics:v1.158.0 \
  -retentionPeriod=30d -search.latencyOffset=0s -search.maxExportSeries=100000000 >/dev/null
VM_URL="http://$(docker port "$VM" 8428/tcp)"
AZURITE_HOST=$(docker port "$AZURITE" 10000/tcp)
wait_for() {
  local description=$1 i
  shift
  for ((i=0; i<30; i++)); do
    if "$@"; then return; fi
    sleep 1
  done
  echo "Timed out: $description" >&2
  return 1
}
wait_for 'VictoriaMetrics health' curl -fs --max-time 2 -o /dev/null "$VM_URL/health"
# Azurite may respond with an HTTP error to this unauthenticated request; only check it is listening.
wait_for 'Azurite accepting connections' curl -s --max-time 2 -o /dev/null "http://$AZURITE_HOST/devstoreaccount1"

# Public Azurite emulator credentials, not used with real Azure storage.
CONN='DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;'
for side in host net; do
  endpoint=$AZURITE_HOST
  if [[ "$side" == net ]]; then endpoint="$AZURITE:10000"; fi
  printf 'type: AZURE\nconfig:\n  storage_account: devstoreaccount1\n  storage_connection_string: "%sBlobEndpoint=http://%s/devstoreaccount1;"\n  container: backfill\n' "$CONN" "$endpoint" > "$WORK/objstore-$side.yaml"
done

# Window: DAYS days, ending at the last 2h boundary before now-3h.
END=$(( ( $(date +%s) - 3*3600 ) / 7200 * 7200 ))
START=$(( END - DAYS*86400 ))
iso() { python3 -c 'from datetime import datetime, timezone; import sys; print(datetime.fromtimestamp(int(sys.argv[1]), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))' "$1"; }
echo "== importing $SERIES series, $(iso $START) .. $(iso $END), 60s interval"
bin/loadgen --vm.url="$VM_URL" --series="$SERIES" --start="$(iso "$START")" --duration=$((DAYS*24))h --interval=60s --workers=2 | tail -1
# Give VictoriaMetrics' insert buffer time to hand the samples to storage, then flush.
sleep 2
curl -fsS -X POST "$VM_URL/internal/force_flush" >/dev/null # POST: v1.158.0+ rejects GET

echo "== building + uploading $((DAYS*12)) blocks"
total=0
for ((t=START; t<END; t+=7200)); do
  out=$(bin/vm-thanos-bridge build-block --vm.url="$VM_URL" --dir="$WORK/blocks" \
        --mint="${t}000" --maxt="$((t+7200))000" --label=prometheus_replica=bf-0 \
        --objstore.config-file="$WORK/objstore-host.yaml" --keep=false)
  s=$(python3 -c 'import sys,json; print(json.loads(sys.argv[1])["samples"])' "$out")
  total=$((total+s))
done
expected=$((SERIES * DAYS * 1440))
echo "   uploaded samples: $total (expected $expected)"
[[ "$total" -eq "$expected" ]]

TH=(docker run --rm --network "$NET" -v "$PWD/$WORK/objstore-net.yaml:/objstore.yaml:ro")
IMAGE=quay.io/thanos/thanos:v0.42.5
echo "== thanos compact (one shot, strict)"
"${TH[@]}" --name "$COMPACTOR" "$IMAGE" compact --data-dir=/tmp/compact --objstore.config-file=/objstore.yaml --consistency-delay=0s \
  --retention.resolution-raw=14d --retention.resolution-5m=90d --retention.resolution-1h=90d \
  --compact.concurrency=2 --downsample.concurrency=2

echo "== bucket verify"
"${TH[@]}" "$IMAGE" tools bucket verify --objstore.config-file=/objstore.yaml --issues=index_known_issues --issues=overlapped_blocks 2>&1 \
  | tee "$WORK/verify.log"
# Some verifiers only log findings rather than returning a failing exit status.
if grep -Eq 'detected issue|found overlapped blocks' "$WORK/verify.log"; then
  echo 'Thanos bucket verify reported block issues' >&2
  exit 1
fi
echo "== bucket inspect"
"${TH[@]}" "$IMAGE" tools bucket inspect --objstore.config-file=/objstore.yaml --output=tsv | tee "$WORK/inspect.tsv"
# Four days guarantee a full epoch-aligned 48h compaction range.
if (( DAYS >= 4 )); then
  awk -F '\t' 'NR > 1 && $9 > 1 && $12 == "0s" {compacted = 1}
              NR > 1 && $12 == "5m0s" {downsampled = 1}
              END {exit !(compacted && downsampled)}' "$WORK/inspect.tsv" || {
    echo 'Expected both compacted raw data and 5m downsampled data' >&2
    exit 1
  }
fi
