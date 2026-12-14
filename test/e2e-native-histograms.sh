#!/usr/bin/env bash
# Native histograms rebuilt from vmrange buckets, end to end:
#
# 1. DAYS days of Prometheus native histograms, remote-written to VictoriaMetrics
#    (which splits them into vmrange buckets) and to a reference Prometheus, plus
#    a histogram in VictoriaMetrics' own layout imported into VictoriaMetrics
# 2. 2h blocks via `vm-thanos-bridge build-block --native-histograms=all`
# 3. Thanos compaction and downsampling (one shot, strict: halts on error)
# 4. Thanos Query over Store Gateway, over a bridge serving everything from
#    VictoriaMetrics, and over Store Gateway plus a bridge that ships the
#    windows after the backfill itself (the hand-off as in production)
# 5. Thanos Query compared with the reference Prometheus (native histograms) and
#    with VictoriaMetrics' raw buckets (VictoriaMetrics layout), raw and downsampled
#
# Needs local binaries: VM_BIN (victoria-metrics-prod), THANOS_BIN, PROMETHEUS_BIN.
set -euo pipefail
cd "$(dirname "$0")/.."
DAYS=${DAYS:-4}
VM_BIN=${VM_BIN:-victoria-metrics-prod}
THANOS_BIN=${THANOS_BIN:-thanos}
PROMETHEUS_BIN=${PROMETHEUS_BIN:-prometheus}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vmbridge-nh.XXXXXXXX")
pids=()
cleanup() {
  local status=$?
  if (( status != 0 )); then
    for log in "$WORK"/*.log; do echo "== $log" >&2; tail -40 "$log" >&2 || true; done
  fi
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf -- "$WORK"
}
trap cleanup EXIT
wait_for() {
  local description=$1 i
  shift
  for ((i=0; i<60; i++)); do
    if "$@" >/dev/null 2>&1; then return; fi
    sleep 1
  done
  echo "Timed out: $description" >&2
  return 1
}
iso() { python3 -I -c 'import sys, datetime; print(datetime.datetime.fromtimestamp(int(sys.argv[1]), datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))' "$1"; }

VM=127.0.0.1:18428
PROM=127.0.0.1:19090
"$VM_BIN" -storageDataPath="$WORK/vm" -httpListenAddr=$VM -retentionPeriod=30d -search.latencyOffset=0s \
  -selfScrapeInterval=10s -search.maxExportSeries=10000000 >"$WORK/vm.log" 2>&1 & pids+=($!)
printf 'global:\n  scrape_interval: 1m\n' >"$WORK/prometheus.yml"
"$PROMETHEUS_BIN" --config.file="$WORK/prometheus.yml" --storage.tsdb.path="$WORK/prom" --web.listen-address=$PROM \
  --web.enable-remote-write-receiver --enable-feature=native-histograms --storage.tsdb.retention.time=30d >"$WORK/prometheus.log" 2>&1 & pids+=($!)
wait_for 'VictoriaMetrics' curl -fs "http://$VM/health"
wait_for 'Prometheus' curl -fs "http://$PROM/-/ready"

NOW=$(date +%s)
START=$(( (NOW - DAYS*86400) / 7200 * 7200 ))
END=$(( NOW / 60 * 60 ))
echo "== writing $DAYS days of histograms: $(iso $START) .. $(iso $END)"
bin/histgen --write-url="http://$VM/api/v1/write" --write-url="http://$PROM/api/v1/write" \
  --import-url="http://$VM/api/v1/import" --start="$(iso $START)" --end="$(iso $END)" --interval=15s
sleep 2
curl -fsS -X POST "http://$VM/internal/force_flush" >/dev/null

printf 'type: FILESYSTEM\nconfig:\n  directory: %s\n' "$WORK/bucket" >"$WORK/objstore.yaml"
LAST=$(( (NOW - 3*3600) / 7200 * 7200 )) # the bridge serves everything newer (and all of it)
echo "== building blocks $(iso $START) .. $(iso $LAST)"
hist_series=0
for ((t=START; t<LAST; t+=7200)); do
  out=$(bin/vm-thanos-bridge build-block --vm.url="http://$VM" --dir="$WORK/blocks" --mint="${t}000" --maxt="$((t+7200))000" \
        --label=prometheus_replica=vmx-0 --native-histograms=all --objstore.config-file="$WORK/objstore.yaml" --keep=false 2>>"$WORK/build.log")
  hist_series=$(( hist_series + $(python3 -I -c 'import sys, json; print(json.loads(sys.argv[1])["histogram_series"])' "$out") ))
done
blocks=$(( (LAST - START) / 7200 ))
echo "   $blocks blocks, $hist_series native histogram series-blocks"
(( hist_series >= blocks * 4 )) # 3 exponential + 1 VictoriaMetrics layout per window

echo "== thanos compact (one shot, strict)"
"$THANOS_BIN" compact --data-dir="$WORK/compact" --objstore.config-file="$WORK/objstore.yaml" --consistency-delay=0s \
  --compact.concurrency=2 --downsample.concurrency=2 --http-address=127.0.0.1:10939 >"$WORK/compact.log" 2>&1
"$THANOS_BIN" tools bucket verify --objstore.config-file="$WORK/objstore.yaml" --issues=index_known_issues --issues=overlapped_blocks >"$WORK/verify.log" 2>&1
if grep -Eq 'detected issue|found overlapped blocks' "$WORK/verify.log"; then
  echo 'Thanos bucket verify reported block issues' >&2
  exit 1
fi
"$THANOS_BIN" tools bucket inspect --objstore.config-file="$WORK/objstore.yaml" --output=tsv >"$WORK/inspect.tsv" 2>/dev/null
awk -F '\t' 'NR > 1 {res[$12]++} END {for (r in res) printf "   %s blocks at resolution %s\n", res[r], r}' "$WORK/inspect.tsv"
if (( DAYS >= 4 )); then
  grep -q '5m0s' "$WORK/inspect.tsv" || { echo 'expected 5m downsampled blocks' >&2; exit 1; }
fi

echo "== bridges + store gateway + query"
# Serves everything from VictoriaMetrics (no shipping): checked on its own.
bin/vm-thanos-bridge run --vm.url="http://$VM" --grpc.address=127.0.0.1:10911 --http.address=127.0.0.1:10912 \
  --label=prometheus_replica=vmx-0 --native-histograms=all --store.retention=$((DAYS*24+24))h \
  --shipper.dir="$WORK/bridge" >"$WORK/bridge.log" 2>&1 & pids+=($!)
# Ships the windows after the backfill itself and serves what isn't in the
# bucket yet: its live chunks of the windows it uploaded equal the blocks'.
bin/vm-thanos-bridge run --vm.url="http://$VM" --grpc.address=127.0.0.1:10961 --http.address=127.0.0.1:10962 \
  --label=prometheus_replica=vmx-0 --native-histograms=all --store.retention=$((DAYS*24+24))h --store.window=1h \
  --objstore.config-file="$WORK/objstore.yaml" --shipper.dir="$WORK/shipper" --shipper.initial-backfill=8h \
  --shipper.upload-delay=5m --shipper.interval=5s >"$WORK/shipper.log" 2>&1 & pids+=($!)
shipped() { curl -fs http://127.0.0.1:10962/metrics | awk '/^vmbridge_shipper_windows_total\{result="uploaded"\}/ {u=$2} /^vmbridge_shipper_pending_windows / {p=$2} END {exit !(u >= 1 && p == 0)}'; }
wait_for 'the shipping bridge to upload its windows' shipped
"$THANOS_BIN" store --objstore.config-file="$WORK/objstore.yaml" --data-dir="$WORK/store" --sync-block-duration=5s \
  --grpc-address=127.0.0.1:10921 --http-address=127.0.0.1:10922 >"$WORK/store.log" 2>&1 & pids+=($!)
# Three queriers: Store Gateway plus the shipping bridge, Store Gateway only, the non-shipping bridge only.
"$THANOS_BIN" query --http-address=127.0.0.1:10932 --grpc-address=127.0.0.1:10931 --endpoint=127.0.0.1:10961 \
  --endpoint=127.0.0.1:10921 --query.replica-label=prometheus_replica >"$WORK/query.log" 2>&1 & pids+=($!)
"$THANOS_BIN" query --http-address=127.0.0.1:10942 --grpc-address=127.0.0.1:10941 --endpoint=127.0.0.1:10921 \
  --query.replica-label=prometheus_replica >"$WORK/query-store.log" 2>&1 & pids+=($!)
"$THANOS_BIN" query --http-address=127.0.0.1:10952 --grpc-address=127.0.0.1:10951 --endpoint=127.0.0.1:10911 \
  --query.replica-label=prometheus_replica >"$WORK/query-bridge.log" 2>&1 & pids+=($!)
stores_up() { local s; s=$(curl -fs "http://127.0.0.1:$1/api/v1/stores") && shift && for p in "$@"; do grep -q "$p" <<<"$s" || return 1; done; }
wait_for 'Thanos Query with both stores' stores_up 10932 10961 10921
wait_for 'Thanos Query with Store Gateway' stores_up 10942 10921
wait_for 'Thanos Query with the bridge' stores_up 10952 10911

if [[ -n "${KEEP_RUNNING:-}" ]]; then
  trap - EXIT
  echo "KEEP_RUNNING: work dir $WORK; pids ${pids[*]}; START=$START END=$END LAST=$LAST"
fi
python3 -I test/compare-native-histograms.py --thanos=http://127.0.0.1:10932 --store-only=http://127.0.0.1:10942 \
  --bridge-only=http://127.0.0.1:10952 --prometheus="http://$PROM" --vm="http://$VM" --bucket="$WORK/bucket" \
  --start="$START" --end="$END" --blocks-end="$LAST" --schema-change=$(( START + (END - START) / 2 ))
echo "== bridge conversion metrics"
for port in 10912 10962; do curl -fs http://127.0.0.1:$port/metrics | grep '^vmbridge_native_histogram' | grep -v ' 0$' | sed "s/^/   :$port /"; done
