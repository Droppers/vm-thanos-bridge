#!/usr/bin/env bash
# Proves that bridge-built blocks survive the full Thanos lifecycle:
# 2h blocks -> compaction (8h, 2d) -> 5m downsampling, plus bucket verify.
#
# 1. synthetic data for DAYS days into a scratch vmsingle
# 2. one 2h block per window via `vm-thanos-bridge build-block`, uploaded to a scratch Azurite
# 3. a one-shot Thanos v0.42.4 compactor (strict: halts on error)
# 4. bucket inspect + verify, and a sample-count check
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .e2e
exec > >(tee .e2e/result.txt) 2>&1

SERIES=${SERIES:-20000}
DAYS=${DAYS:-3}
NET=bfnet
CONN_HOST='DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:20000/devstoreaccount1;'
CONN_NET=${CONN_HOST/127.0.0.1:20000/bf-azurite:10000}
WORK=.e2e/work
mkdir -p "$WORK"
for side in host net; do
  conn=$CONN_HOST; [ $side = net ] && conn=$CONN_NET
  printf 'type: AZURE\nconfig:\n  storage_account: devstoreaccount1\n  storage_connection_string: "%s"\n  container: backfill\n' "$conn" > "$WORK/objstore-$side.yaml"
done

cleanup() { docker rm -f bf-vm bf-azurite >/dev/null 2>&1 || true; docker network rm $NET >/dev/null 2>&1 || true; }
cleanup
docker network create $NET >/dev/null
docker run -d --name bf-azurite --network $NET -p 20000:10000 mcr.microsoft.com/azure-storage/azurite:3.38.0 \
  azurite-blob --blobHost 0.0.0.0 --loose --skipApiVersionCheck --disableProductStyleUrl >/dev/null
docker run -d --name bf-vm --network $NET -p 28428:8428 victoriametrics/victoria-metrics:v1.157.0 \
  -retentionPeriod=30d -search.latencyOffset=0s -search.maxExportSeries=100000000 >/dev/null
sleep 4

# Window: DAYS days, ending at the last 2h boundary before now-3h.
END=$(( ( $(date +%s) - 3*3600 ) / 7200 * 7200 ))
START=$(( END - DAYS*86400 ))
iso() { date -u -r "$1" +%Y-%m-%dT%H:%M:%SZ; }
echo "== importing $SERIES series, $(iso $START) .. $(iso $END), 60s interval"
bin/loadgen --vm.url=http://127.0.0.1:28428 --series="$SERIES" --start="$(iso $START)" --duration=$((DAYS*24))h --interval=60s --workers=2 | tail -1
curl -s 127.0.0.1:28428/internal/force_flush; sleep 2

echo "== building + uploading $((DAYS*12)) blocks"
total=0
for ((t=START; t<END; t+=7200)); do
  out=$(bin/vm-thanos-bridge build-block --vm.url=http://127.0.0.1:28428 --dir="$WORK/blocks" \
        --mint="$(iso $t)" --maxt="$(iso $((t+7200)))" --label=prometheus_replica=bf-0 \
        --objstore.config-file="$WORK/objstore-host.yaml" --keep=false 2>/dev/null)
  s=$(python3 -c 'import sys,json; print(json.loads(sys.argv[1])["samples"])' "$out")
  total=$((total+s))
done
echo "   uploaded samples: $total (expected $((SERIES * DAYS * 1440)))"

TH="docker run --rm --network $NET -v $PWD/$WORK/objstore-net.yaml:/objstore.yaml:ro quay.io/thanos/thanos:v0.42.4"
echo "== thanos compact (one shot, strict)"
$TH compact --data-dir=/tmp/compact --objstore.config-file=/objstore.yaml --consistency-delay=0s \
  --retention.resolution-raw=14d --retention.resolution-5m=90d --retention.resolution-1h=90d \
  --compact.concurrency=2 --downsample.concurrency=2 2>&1 | grep -E 'level=(error|warn)|compact blocks|downsampled|halt' | cut -c1-220 || true

echo "== bucket verify"
$TH tools bucket verify --objstore.config-file=/objstore.yaml --issues=index_known_issues --issues=overlapped_blocks 2>&1 \
  | grep -E 'level=(error|warn)|issue|completed' | cut -c1-200
echo "== bucket inspect"
$TH tools bucket inspect --objstore.config-file=/objstore.yaml 2>&1 | grep -E '^\|' | cut -d'|' -f2-6,9,11,13

cleanup
