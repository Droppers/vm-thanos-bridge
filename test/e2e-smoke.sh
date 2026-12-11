#!/usr/bin/env bash
# Verify the same samples through the live bridge and through Thanos Store Gateway.
# VM_MODE=single (default) runs VictoriaMetrics single-node; VM_MODE=cluster runs vmstorage x2,
# vminsert and vmselect, and points the bridge at vmselect.
# GRPC_TLS=1 serves the bridge's gRPC with mutual TLS; Thanos Query connects with a client certificate.
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${VM_MODE:-single}
grpc_tls=${GRPC_TLS:-}
vm_version=${VM_VERSION:-v1.158.0}
work=$(mktemp -d "${TMPDIR:-/tmp}/vmbridge-smoke.XXXXXXXX")
containers=()
network=
pids=()
cleanup() {
  local status=$?
  if (( status != 0 )); then
    for c in ${containers[@]+"${containers[@]}"}; do echo "== container $c" >&2; docker logs "$c" 2>&1 | tail -50 >&2 || true; done
    for log in "$work"/*.log; do
      if [[ -f "$log" ]]; then echo "== $log" >&2; tail -100 "$log" >&2; fi
    done
  fi
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for c in ${containers[@]+"${containers[@]}"}; do docker rm -fv "$c" >/dev/null 2>&1 || true; done
  if [[ -n "$network" ]]; then docker network rm "$network" >/dev/null 2>&1 || true; fi
  rm -rf -- "$work"
}
trap cleanup EXIT

wait_for() {
  local description=$1
  shift
  for ((i=0; i<30; i++)); do
    if "$@"; then return; fi
    sleep 1
  done
  echo "Timed out: $description" >&2
  return 1
}

case "$mode" in
single)
  vm=$(docker run -d -p 127.0.0.1::8428 "victoriametrics/victoria-metrics:$vm_version" \
    -retentionPeriod=3d -search.latencyOffset=0s)
  containers+=("$vm")
  vm_url="http://$(docker port "$vm" 8428/tcp)"
  health_url="$vm_url/health"
  import_url="$vm_url/api/v1/import"
  flush_url="$vm_url/internal/force_flush"
  ;;
cluster)
  network=vmbridge-smoke-$$
  docker network create "$network" >/dev/null
  for i in 1 2; do
    c=$(docker run -d --network "$network" --name "$network-storage-$i" \
      "victoriametrics/vmstorage:$vm_version-cluster" -retentionPeriod=3d)
    containers+=("$c")
  done
  nodes="$network-storage-1,$network-storage-2"
  insert=$(docker run -d --network "$network" -p 127.0.0.1::8480 "victoriametrics/vminsert:$vm_version-cluster" \
    -storageNode="${nodes//,/:8400,}:8400")
  containers+=("$insert")
  select=$(docker run -d --network "$network" -p 127.0.0.1::8481 "victoriametrics/vmselect:$vm_version-cluster" \
    -storageNode="${nodes//,/:8401,}:8401" -search.latencyOffset=0s)
  containers+=("$select")
  select_root="http://$(docker port "$select" 8481/tcp)"
  vm_url="$select_root/select/0/prometheus"
  health_url="$select_root/health"
  import_url="http://$(docker port "$insert" 8480/tcp)/insert/0/prometheus/api/v1/import"
  flush_url= # vmstorage makes new data searchable within seconds
  wait_for 'vminsert health' curl -fs --max-time 2 -o /dev/null "http://$(docker port "$insert" 8480/tcp)/health"
  ;;
*)
  echo "unknown VM_MODE=$mode (single or cluster)" >&2
  exit 2
  ;;
esac
wait_for 'VictoriaMetrics health' curl -fs --max-time 2 -o /dev/null "$health_url"

# Use the previous closed 2h window so the shipper can pick it up immediately.
start=$(( $(date +%s) / 7200 * 7200 - 7200 ))
for instance in a b; do
  printf '{"metric":{"__name__":"vmbridge_ci_smoke","instance":"%s"},"values":[3,7],"timestamps":[%d,%d]}\n' \
    "$instance" "$(( (start+1)*1000 ))" "$(( (start+2)*1000 ))"
done | curl -fsS --max-time 10 --data-binary @- "$import_url"
flush_ready() {
  { [[ -z "$flush_url" ]] || curl -fs --max-time 2 -o /dev/null -X POST "$flush_url"; } &&
    curl -fs --max-time 2 -G "$vm_url/api/v1/query" --data-urlencode 'query=sum(vmbridge_ci_smoke)' \
      --data-urlencode "time=$((start+2))" | jq -e '.data.result[0].value[1] == "14"' >/dev/null
}
wait_for 'synthetic data visible in VictoriaMetrics' flush_ready

# The native export decodes to exactly what the JSON export returns, and Series() gives
# identical chunks with both.
VMBRIDGE_TEST_VM_URL="$vm_url" VMBRIDGE_TEST_IMPORT_URL="$import_url" VMBRIDGE_TEST_FLUSH_URL="$flush_url" \
  go test -count=1 -run 'TestNativeMatchesJSONLive|TestSeriesNativeMatchesJSONLive' -v ./pkg/vm ./pkg/store | grep -E '^(--- |ok|FAIL)|native_test|live_test'

ports=$(python3 - <<'PY'
import socket
from contextlib import ExitStack

with ExitStack() as stack:
    sockets = [stack.enter_context(socket.socket()) for _ in range(5)]
    for sock in sockets:
        sock.bind(("127.0.0.1", 0))
    print(*(sock.getsockname()[1] for sock in sockets))
PY
)
read -r bridge_grpc bridge_http gateway_grpc live_http bucket_http <<< "$ports"

mkdir "$work/bucket"
printf 'type: FILESYSTEM\nconfig:\n  directory: "%s/bucket"\n' "$work" > "$work/bucket.yaml"
bridge_tls=() query_tls=()
if [[ -n "$grpc_tls" ]]; then
  go run ./hack/gencerts -dir "$work/tls"
  bridge_tls=(--grpc.tls-cert="$work/tls/server.crt" --grpc.tls-key="$work/tls/server.key" --grpc.tls-client-ca="$work/tls/ca.crt")
  query_tls=(--grpc-client-tls-secure --grpc-client-tls-ca="$work/tls/ca.crt"
    --grpc-client-tls-cert="$work/tls/client.crt" --grpc-client-tls-key="$work/tls/client.key")
fi
bin/vm-thanos-bridge run --vm.url="$vm_url" --label=cluster=ci \
  --grpc.address="127.0.0.1:$bridge_grpc" --http.address="127.0.0.1:$bridge_http" ${bridge_tls[@]+"${bridge_tls[@]}"} \
  --shipper.dir="$work/shipper" --shipper.initial-backfill=4h --shipper.upload-delay=0s \
  --shipper.interval=1s --objstore.config-file="$work/bucket.yaml" >"$work/bridge.log" 2>&1 &
pids+=("$!")
wait_for 'bridge readiness' curl -fs --max-time 2 -o /dev/null "http://127.0.0.1:$bridge_http/-/ready"

# Use separate Queriers so the live endpoint can't mask missing data in the bucket.
check_query() {
  curl -fs --max-time 2 -G "http://127.0.0.1:$1/api/v1/query" \
    --data-urlencode 'query=sum_over_time(vmbridge_ci_smoke{cluster="ci"}[10s])' \
    --data-urlencode "time=$((start+2))" --data-urlencode 'partial_response=false' \
    > "$work/query.log" && jq -e '
      .status == "success" and ((.warnings // []) | length == 0) and
      ([.data.result[] | [.metric.instance, .value[1]]] | sort) == [["a", "10"], ["b", "10"]]
    ' "$work/query.log" >/dev/null
}
query_store() {
  local name=$1 http_port=$2 grpc_port=$3
  shift 3
  thanos query --http-address="127.0.0.1:$http_port" --grpc-address=127.0.0.1:0 \
    --endpoint="127.0.0.1:$grpc_port" "$@" >"$work/$name.log" 2>&1 &
  pids+=("$!")
  wait_for "$name returned both series with complete samples" check_query "$http_port"
  echo "$name: verified both series"
}
if [[ -n "$grpc_tls" ]]; then echo 'bridge gRPC: mutual TLS'; fi
query_store 'live-query' "$live_http" "$bridge_grpc" ${query_tls[@]+"${query_tls[@]}"}

check_block() {
  local file
  for file in "$work"/bucket/*/meta.json; do
    if [[ -f "$file" ]] && jq -e '.stats.numSamples == 4 and .stats.numSeries == 2' "$file" >/dev/null; then
      return 0
    fi
  done
  return 1
}
wait_for 'shipped block with all four samples' check_block
thanos store --grpc-address="127.0.0.1:$gateway_grpc" --http-address=127.0.0.1:0 \
  --data-dir="$work/gateway" --objstore.config-file="$work/bucket.yaml" >"$work/gateway.log" 2>&1 &
pids+=("$!")
query_store 'bucket-query' "$bucket_http" "$gateway_grpc"
