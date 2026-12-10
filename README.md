# vm-thanos-bridge

A Thanos sidecar for VictoriaMetrics: run VictoriaMetrics instead of Prometheus, and keep
Thanos for querying and long-term storage.

> **Status:** experimental. The on-disk and on-the-wire formats it produces are the standard
> Thanos/Prometheus ones, but the project is young; test it against your own setup first.

## Overview

`vm-thanos-bridge` runs next to VictoriaMetrics (a single-node instance, or a cluster's vmselect) and
does for it what the thanos-sidecar does for Prometheus:

* **Serves recent data** to Thanos Query over the Thanos StoreAPI and InfoAPI.
* **Ships blocks**: every closed time window (2h by default) is turned into a Thanos-compatible
  TSDB block and uploaded to object storage, where Thanos Store Gateway and Compactor take over
  (compaction, downsampling, retention).
* **Serves rules, alerts, targets and metric metadata** over the Thanos Rules, Targets and Metadata
  APIs, from vmalert, vmagent or vmsingle, and VictoriaMetrics, like the sidecar proxies them from
  Prometheus:
  Thanos Query's `/api/v1/rules`, `/alerts`, `/targets` and `/metadata` (and Grafana's metric
  browser and data source rules) keep working.

This combines the strengths of both systems. VictoriaMetrics scrapes and stores recent data with
a small memory footprint, without a Prometheus TSDB head (vmsingle can scrape by itself, or receive
from vmagent; larger setups use the cluster version). Thanos keeps providing object storage, downsampling, long retention, deduplication
across replicas, and a single PromQL endpoint for Grafana and other clients. No Thanos Receive is
needed.

```
 targets ◄── scrape ── vmsingle ◄─────────── vmalert (rules, alerts)
                          ▲                      ▲
        export, series,   │                      │ /api/v1/rules
        labels, targets,  │                      │
        metadata          │                      │
                    ┌─────┴──────────────────────┴─────┐
                    │ vm-thanos-bridge                 │  external labels,
                    │ (next to each vmsingle replica)  │  e.g. prometheus_replica=<pod>
                    └─────┬──────────────────────┬─────┘
      StoreAPI, InfoAPI,  ▲                      │ 2h blocks
      Rules, Targets,     │                      ▼
      Metadata (gRPC)     │                object storage ◄── Compactor
                          │                      ▲
  Grafana ──► Thanos Query ────────────► Store Gateway
```

Arrows point from the component that calls or writes to the one it uses. With the cluster version,
the bridges read from vmselect instead (see [VictoriaMetrics cluster](#victoriametrics-cluster)). Queries keep full PromQL
semantics: Thanos Query evaluates PromQL itself and only asks the bridge for raw samples, exactly as
it does with a sidecar.

## When not to use it

The bridge replaces the sidecar, not every Prometheus feature. Stay with Prometheus if you depend on:

* **Native histograms.** VictoriaMetrics stores classic histograms only. A target exposing a
  histogram in both forms is stored with its `_bucket` series, so queries written for the native
  form (as Prometheus stores it with `scrape_native_histograms`) need the classic form.
* **PromQL semantics in rules.** vmalert evaluates rules with MetricsQL; `rate()` and `increase()`
  differ in details (no extrapolation). Thanos Ruler, or vmalert querying Thanos Query, keeps PromQL.
* **Exemplars.** VictoriaMetrics does not store them.
* **Exact label and series lookups by time.** VictoriaMetrics' index has day granularity, so
  label values and series from earlier the same day can show up for a shorter range.

See [Limitations](#limitations) for the details and smaller differences. The project is
experimental: run it next to your existing setup and compare (`vm-thanos-bridge verify` helps)
before relying on it.

## How it works

### Serving recent data

The StoreAPI is implemented on top of VictoriaMetrics' HTTP API:

* **Series**: label matchers become a VictoriaMetrics series selector; matchers on external labels
  are evaluated locally. Samples are read with VictoriaMetrics' native export (see
  [Shipping blocks](#shipping-blocks); `--store.export-format=json` uses `/api/v1/export`),
  trimmed to the requested range, re-encoded into XOR chunks (≤120 samples each), labelled with
  the external labels, and streamed in label order through an external sort with a fixed memory
  budget that spills to disk. Staleness markers are preserved. Both formats return identical
  chunks (tested against a real VictoriaMetrics, single-node and cluster).
* **LabelNames / LabelValues**: `/api/v1/labels` and `/api/v1/label/<name>/values`, plus the
  external labels.
* Supports response batching, `WithoutReplicaLabels`, `Limit`, and vertical query sharding
  (see [Query sharding](#query-sharding)).
* The advertised time range starts at `now − store.window` (6h by default, so Thanos only routes
  recent queries to the bridge, as with a sidecar) and is extended back to the oldest window that
  is not yet reliably queryable from the bucket. It never reaches beyond `store.retention`.
* Concurrent exports are capped (`store.max-concurrent-series`) to bound VictoriaMetrics' memory.

### Shipping blocks

* Windows are aligned to the epoch, like Prometheus blocks. A window is built once
  `end + shipper.upload-delay` has passed, so moderately late samples are included.
* Windows are read with VictoriaMetrics' native export (`/api/v1/export/native`): VictoriaMetrics
  sends its storage blocks as they are on disk, without decompressing them or formatting samples as
  JSON, and the bridge decodes them without parsing text. This takes much less CPU on both sides
  than the JSON export. The native format is not formally documented: every block is validated, and
  if a native export can't be decoded (or the endpoint is missing), the window is built again from
  the JSON export, which is used from then on (`--shipper.export-format=json` uses it right away).
* Both exports stream storage blocks, so a series arrives in several fragments, mostly right after
  each other. The bridge joins them before encoding (`--shipper.coalesce-samples`); fragments that
  arrive later are merged in the sort below. The block is the same either way.
* Blocks are built in a streaming fashion: chunks are encoded as series arrive, buffered up to
  `--shipper.run-buffer-mb`, sorted by labels and spilled to disk in runs, which are k-way merged
  into the block's chunk files and index. Memory doesn't grow with the number of samples (see
  [Memory](#memory)). Large instances export each window in several requests, split by metric name
  (about `--shipper.series-per-shard` series each).
* Each block carries a `meta.json` with the Thanos section (external labels, resolution 0,
  source `vm-bridge`). Files are uploaded chunks first and `meta.json` last, so Thanos never treats
  a partially uploaded block as complete.

See [Shipping guarantees](#shipping-guarantees) for how duplicates and gaps are avoided.

### Scrape configuration from the Prometheus Operator

`vm-thanos-bridge promconfig-sync` turns the configuration the Prometheus Operator generates for a
`Prometheus` resource (the gzipped Secret) into a VictoriaMetrics scrape configuration (for
vmsingle's `-promscrape.config` or vmagent). It removes the settings VictoriaMetrics does not accept
(external labels, rule files, storage, ...) and substitutes `$(VAR)` placeholders, so
VictoriaMetrics scrapes exactly the targets the operator would configure for
Prometheus: all ServiceMonitors, PodMonitors, Probes and ScrapeConfigs keep working.

## Installation

* **Container image** (linux/amd64, linux/arm64): `ghcr.io/droppers/vm-thanos-bridge:<version>`
  ([releases](https://github.com/Droppers/vm-thanos-bridge/releases); `latest` follows the newest
  release).
* **Binaries** for Linux and macOS (amd64, arm64) on the
  [releases page](https://github.com/Droppers/vm-thanos-bridge/releases), with checksums.
* **From source** (Go version in `go.mod`):
  `go install github.com/Droppers/vm-thanos-bridge/cmd/vm-thanos-bridge@latest`, or `make build`.

`vm-thanos-bridge version` prints the version; the `vmbridge_build_info` metric exposes it too.

## Getting started

* **Try it on one machine:** [examples/docker-compose](examples/docker-compose) runs VictoriaMetrics,
  vmalert, the bridge and Thanos with Docker Compose; the first blocks reach the bucket within
  ~15 minutes.
* **Kubernetes:** [examples/kubernetes](examples/kubernetes) deploys two replicas next to an
  existing Thanos installation.

### Requirements

* VictoriaMetrics single-node (tested with v1.157.0), scraping by itself (`-promscrape.config`) or
  fed by vmagent, or VictoriaMetrics cluster (tested with v1.157.0-cluster; see
  [VictoriaMetrics cluster](#victoriametrics-cluster)). vmalert (same version) for rules and alerts.
* Thanos Query, Store Gateway and Compactor (tested with v0.42.x).
* Object storage supported by [thanos-io/objstore](https://github.com/thanos-io/objstore)
  (S3, GCS, Azure Blob, ...), configured in the same format as for the Thanos sidecar.

### Running

Run the bridge in the same pod as VictoriaMetrics (and vmalert), with a persistent volume for its
working directory. For high availability, run two or more replicas that scrape the same targets and
differ only in their replica label.

```sh
vm-thanos-bridge run \
  --vm.url=http://localhost:8428 \
  --rules.url=http://localhost:8880 \
  --label=prometheus_replica=$(POD_NAME) \
  --objstore.config-file=/etc/thanos/objstore.yaml \
  --shipper.dir=/data/vmbridge \
  --store.retention=48h
```

Configure VictoriaMetrics with a `-retentionPeriod` a little longer than `--store.retention`, and
keep `--shipper.max-catch-up` below it. Give the pod a `terminationGracePeriodSeconds` a little
above `--shipper.shutdown-upload-timeout` (default 5m), so a restart lets a block upload in progress
finish instead of interrupting it. Targets and metadata are read from `--vm.url`; when vmagent
scrapes, add `--targets.url=http://localhost:8429`.

Register the bridge with Thanos Query like a sidecar, and deduplicate on the replica label, at query
time and in the Compactor. Use the Compactor's penalty algorithm: its default merge interleaves the
samples of the replicas, which can make counters go down in compacted data.

```sh
thanos query \
  --endpoint=dnssrv+_grpc._tcp.vm.monitoring.svc.cluster.local \
  --query.replica-label=prometheus_replica \
  ...
thanos compact \
  --deduplication.replica-label=prometheus_replica \
  --deduplication.func=penalty \
  ...
```

### VictoriaMetrics cluster

The bridge also works with the cluster version: point `--vm.url` at vmselect, including the tenant.
In a cluster, vmagent scrapes, so targets come from vmagent:

```sh
vm-thanos-bridge run \
  --vm.url=http://vmselect:8481/select/0/prometheus \
  --targets.url=http://vmagent:8429 \
  --rules.url=http://vmalert:8880 \
  --label=prometheus_replica=$(POD_NAME) \
  ...
```

* **Topology.** The bridges only read from vmselect; replication and deduplication of the data are
  the cluster's business. Run two bridges (e.g. a StatefulSet of 2 with
  `--shipper.stagger-per-ordinal`) with different replica labels: both serve the StoreAPI and both
  ship the same blocks, which the Compactor deduplicates. A single bridge works too: while it is
  down, Thanos Query has only the data already in the bucket, and the shipper catches up afterwards
  (within `--shipper.max-catch-up`).
* **Unavailable vmstorage nodes.** vmselect would answer series and label requests with whatever the
  reachable nodes have. The bridge asks for `deny_partial_response=1` and treats partial responses as
  errors, so Thanos Query sees the bridge as unavailable instead of getting incomplete data, and
  block builds are retried instead of shipping incomplete blocks.
* **Health and targets.** Readiness checks vmselect's `/health`. vmselect has no targets API: without
  `--targets.url`, the Targets API is disabled. Metric metadata is read from vmselect; it is empty
  unless metadata reaches your cluster (`--metadata.url=none` disables the API).
* **Deduplication of HA vmagents.** If two vmagents write the same series, configure
  `-dedup.minScrapeInterval` on vmstorage and vmselect, as VictoriaMetrics recommends: the bridge
  exports what vmselect returns.
* **Tenants.** One bridge per tenant (`/select/<accountID>/prometheus`), with the tenant as an
  external label, e.g. `--label=tenant=<accountID>`.
* **Export limits.** Every window is exported once per bridge, split by metric name on large
  instances (`--shipper.series-per-shard`). vmselect's export limits (`-search.maxExportSeries`,
  `-search.maxExportDuration`) must allow one such request. With replication, `series/count` counts
  every replica, so the automatic split may use more requests than needed.

## Security

The bridge has no authentication of its own; protect it like a Thanos sidecar.

* **gRPC (StoreAPI and the other Thanos APIs).** Anyone who can reach `--grpc.address` can read all
  data within the retention, and the Rules and Targets APIs expose your alerting rules and scrape
  targets. Keep the port on a trusted network, or enable TLS: `--grpc.tls-cert` and
  `--grpc.tls-key` encrypt the connection, and `--grpc.tls-client-ca` also requires clients (Thanos
  Query) to present a certificate signed by that CA. The files are read again when they change, so
  rotated certificates (e.g. from cert-manager) are used without a restart. Thanos Query connects
  with `--grpc-client-tls-secure`, `--grpc-client-tls-ca`, `--grpc-client-tls-cert` and
  `--grpc-client-tls-key` (the same flags as for TLS-enabled sidecars). These flags correspond to the
  sidecar's `--grpc-server-tls-*` flags.
* **HTTP (`--http.address`).** `/metrics`, the health endpoints and, if enabled, `/debug/pprof` are
  served without TLS or authentication. Keep the port internal; enable pprof only while debugging.
* **Object storage and VictoriaMetrics.** The bridge needs write access to the bucket (it uploads,
  and deletes its own partial uploads) and read access to VictoriaMetrics' export and series APIs.

## Configuration

### `vm-thanos-bridge run`

| Flag | Default | Description |
|---|---|---|
| `--vm.url` | `http://localhost:8428` | VictoriaMetrics URL: single-node, or vmselect with the tenant (`http://vmselect:8481/select/0/prometheus`) |
| `--vm.timeout` | `30m` | HTTP timeout for VictoriaMetrics requests (window exports can take minutes) |
| `--label` | | External label `name=value`, repeatable |
| `--replica-label` | `prometheus_replica` | External label(s) Thanos deduplicates on, repeatable |
| `--grpc.address` | `:10901` | StoreAPI / InfoAPI / gRPC health |
| `--grpc.tls-cert` | | Server certificate (PEM) for gRPC; plaintext when empty. Reloaded when the file changes. See [Security](#security) |
| `--grpc.tls-key` | | Its private key (PEM) |
| `--grpc.tls-client-ca` | | CA for client certificates (PEM): enables mutual TLS, clients without a valid certificate are rejected |
| `--grpc.tls-min-version` | `1.3` | Minimum TLS version: `1.0`, `1.1`, `1.2` or `1.3` |
| `--http.address` | `:10902` | `/metrics`, `/-/healthy`, `/-/ready` |
| `--http.enable-pprof` | `false` | Also serve `/debug/pprof` (unauthenticated) |
| `--objstore.config-file` | | Thanos objstore configuration; shipping is disabled when empty |
| `--objstore.config` | | Same, inline YAML |
| `--store.retention` | `48h` | Oldest data the StoreAPI serves (VictoriaMetrics' retention) |
| `--store.window` | `6h` | Serve at least this far back, plus everything not yet in the bucket; `0` serves the full retention. A small value (e.g. `1m`) serves only what is not reliably in the bucket yet: least overlap, fewest exports |
| `--store.max-samples` | `50000000` | Maximum samples per Series() call (`0` = unlimited) |
| `--store.max-concurrent-series` | `4` | Concurrent Series() exports from VictoriaMetrics |
| `--store.coalesce-wait` | `100ms` | How long the shards of a sharded query wait for each other to share one export |
| `--store.sort-buffer-mb` | `64` | In-memory sort budget per Series() call before spilling |
| `--store.tmp-dir` | `<shipper.dir>/store-tmp` | Spill directory for Series() sorting |
| `--store.export-format` | `native` | `native` (`/api/v1/export/native`; falls back to `json` if it can't be decoded) or `json` (`/api/v1/export`) for Series() |
| `--store.export-reduce-mem` | `false` | With `--store.export-format=json`: always use `reduce_mem_usage` exports (by default only for selectors without an exact metric name) |
| `--shipper.dir` | `/data/vmbridge` | Block builds and shipper state; use a persistent volume |
| `--shipper.block-duration` | `2h` | Window (block) size |
| `--shipper.upload-delay` | `30m` | Wait after a window closes before building it |
| `--shipper.stagger-per-ordinal` | `0` | Extra upload delay per StatefulSet ordinal (trailing `-N` of `$POD_NAME`), so replicas don't build blocks at the same time |
| `--shipper.max-backoff` | `30m` | Maximum retry backoff after failed windows or object storage errors |
| `--shipper.max-catch-up` | `44h` | Never build windows older than this; keep below VictoriaMetrics' retention |
| `--shipper.handoff-grace` | `30m` | Keep serving a window through the StoreAPI this long after its upload |
| `--shipper.initial-backfill` | `0` | On first start, also ship windows this far back |
| `--shipper.interval` | `1m` | How often to look for closed windows |
| `--shipper.run-buffer-mb` | `64` | Block build memory before spilling a sorted run |
| `--shipper.scan-bucket` | `true` | Scan the bucket on start so overlapping blocks are never uploaded |
| `--shipper.shutdown-upload-timeout` | `5m` | On shutdown, let an upload in progress finish for up to this long (`0` = abort it). A second signal stops right away. Set the pod's `terminationGracePeriodSeconds` above it |
| `--shipper.export-shards` | `0` | Split window exports into N requests by metric name (`0` = automatic) |
| `--shipper.series-per-shard` | `1000000` | Target series per export request in automatic mode |
| `--shipper.export-format` | `native` | `native` (`/api/v1/export/native`; falls back to `json` if it can't be decoded) or `json` (`/api/v1/export` with `reduce_mem_usage`) |
| `--shipper.coalesce-samples` | `0` | Samples kept to join a series' fragments before encoding (`0` = 2Mi, about 64 MiB; negative = off). More helps when VictoriaMetrics has many CPUs: its export workers interleave fragments in 1 MiB batches each |
| `--rules.url` | | vmalert URL for the Thanos Rules API (rules and alerts); disabled when empty |
| `--targets.url` | `--vm.url` | URL serving `/api/v1/targets` for the Thanos Targets API (vmagent if it scrapes); disabled by default for vmselect; `none` disables it |
| `--metadata.url` | `--vm.url` | URL serving `/api/v1/metadata` for the Thanos Metadata API; `none` disables it |
| `--log.level` | `info` | `debug`, `info` or `warn` |

### Other commands

* `vm-thanos-bridge promconfig-sync --in=<prometheus.yaml.gz> --out=<scrape.yaml> [--env NAME=VALUE] [--once]`
  keeps a VictoriaMetrics scrape configuration in sync with the operator-generated Prometheus
  configuration (default interval 30s; `--once` for init containers).
* `vm-thanos-bridge build-block --vm.url=... --mint=... --maxt=... --label=... [--objstore.config-file=...]`
  builds (and optionally uploads) a block for one window and prints its statistics as JSON.
  Useful for backfills and capacity tests.
* `vm-thanos-bridge verify` runs continuous correctness checks and exposes the results as metrics
  (`vmverify_*`) and JSON (`/mismatches`, `/queries`):
  * **Differential fuzzer** (`--vm.url`, `--store.address`, `--label`): random StoreAPI requests
    (Series, LabelNames, LabelValues with random matchers, odd time ranges, sharding, limits,
    `WithoutReplicaLabels`, `SkipChunks`) are answered by Thanos Store Gateway from the blocks one
    replica uploaded, and by the bridge code in-process from that replica's VictoriaMetrics. The
    answers must match sample for sample, and chunks byte for byte. Known differences (VictoriaMetrics'
    day-granular series index, values rounded differently after merges) are counted separately. A case
    with differences is run again after `--fuzz.recheck-delay` (30s): if the recheck is clean, it is
    counted as transient. Requests with a limit are compared with Store Gateway's complete answer, since
    it applies limits per block. `--replay=<file>` runs the cases of a `/mismatches` dump again.
  * **Query checks** (`--query.url`, `--query.frontend-url`, `--query.reference-url`,
    `--query.file`): range queries through Query Frontend must equal Thanos Query's exactly, with
    Query split at the same interval (`--query.frontend-split-interval`; the first range of a query
    depends on its start in Thanos) and both with `dedup=false` (penalty deduplication of HA replicas
    depends on the start too, and the frontend does not cache such requests); and stay within a per-query tolerance
    (`# tol=0.05` in the query file) of a reference stack such as Prometheus with the Thanos sidecar.
    As a baseline, the reference's own replicas are compared with each other (the query rewritten to
    group by the replica label): scrape timing makes some data (e.g. a load-balanced API server)
    differ between Prometheus replicas as much as between Prometheus and VictoriaMetrics.
    Avoid queries selecting every series: uncached and sharded, they are expensive for Store Gateway.

## Monitoring

| Metric | Description |
|---|---|
| `vmbridge_shipper_oldest_unshipped_window_age_seconds` | Time since the end of the oldest closed window whose data is not in the bucket; normally below upload delay + build time; alert well before `max-catch-up` |
| `vmbridge_shipper_storeapi_window_start_timestamp_seconds` | Start of the oldest window the StoreAPI still serves because it is not yet reliably queryable from the bucket |
| `vmbridge_shipper_windows_total{result}` | Windows by outcome: `uploaded`, `empty`, `covered`, `failed`, `abandoned`, `recovered` |
| `vmbridge_shipper_pending_windows` | Closed windows waiting to be shipped |
| `vmbridge_shipper_last_success_timestamp_seconds` | Time of the last successful upload |
| `vmbridge_shipper_last_uploaded_window_end_timestamp_seconds` | End of the most recently uploaded window |
| `vmbridge_shipper_phase_duration_seconds{phase}` | Duration of the ingest, write and upload phases |
| `vmbridge_shipper_last_block_series`, `..._samples` | Size of the last uploaded block |
| `vmbridge_shipper_upload_resumed_bytes_total` | Bytes not uploaded again because an interrupted earlier attempt of the same block had stored them |
| `vmbridge_shipper_native_export_fallbacks_total` | Windows built again with the JSON export because the native export could not be decoded |
| `vmbridge_store_native_export_fallbacks_total` | Series() switched to the JSON export because the native export could not be decoded |
| `vmbridge_store_requests_total{method,result}` | StoreAPI requests |
| `vmbridge_store_request_duration_seconds{method}` | StoreAPI latency |
| `vmbridge_store_series_per_request`, `vmbridge_store_samples_per_request` | Series() result sizes |
| `vmbridge_store_series_waiting` | Exports waiting for an export slot |
| `vmbridge_store_exports_total` | VictoriaMetrics exports run for Series() calls |
| `vmbridge_store_coalesced_requests_total` | Series() calls served by a sibling shard's export |
| `vmbridge_store_sort_spill_runs_total` | Sorted runs spilled to disk by Series() |
| `vmbridge_store_merged_fragments_total` | Series fragments merged from `reduce_mem_usage` exports |
| `vmbridge_sidecar_api_requests_total{api,result}` | Rules, Targets and Metadata API requests |
| `vmbridge_build_info{version,revision,goversion}` | Build information (always 1) |

Suggested alerts: `vmbridge_shipper_oldest_unshipped_window_age_seconds > 4 * 3600`, and any
increase of `vmbridge_shipper_windows_total{result="abandoned"}`.

## Design

### Shipping guarantees

* **At most one block per window and replica.** The block's ULID is persisted before the upload
  starts, and a failed upload is retried with the same block (same ULID, so the retry is idempotent).
  Before a window is ever built again, an in-flight block is resolved against the bucket: a block with
  `meta.json` counts as shipped, anything else is deleted as a partial upload. While the outcome is
  unknown (the object storage cannot be reached), nothing is rebuilt.
* **Interrupted uploads resume.** A built block stays in `--shipper.dir` until it is uploaded, also
  across restarts: after a crash or a restart, the upload continues with the same block (if it is
  complete and still matches the window and external labels) instead of building the window again,
  and files that an earlier attempt stored completely are not uploaded again. On shutdown, an upload
  in progress may finish first (`--shipper.shutdown-upload-timeout`). A build that is interrupted
  starts over.
* **Backoff instead of busy retries.** Failed windows back off exponentially. An object storage error
  pauses the shipper as a whole, so an outage neither rebuilds every pending window from VictoriaMetrics
  over and over nor fills the disk with built blocks.
* **No overlapping uploads.** On start the shipper scans the bucket. Only blocks of its own replica,
  or blocks the compactor produced from this stream (replica labels removed, or
  `prometheus_replica="deduped"`), count as coverage; blocks marked for deletion do not, and a window
  must be covered completely. The scan fails closed: unreadable metadata or marker state stops
  shipping instead of risking duplicates.
* **Durable state.** The shipper state is written with fsync and copy-on-write (memory only advances
  after a successful write). An unusable state file (corrupt, or from a newer version) is moved aside;
  the shipper then recovers from the bucket scan.
* **No silent gaps.** Windows that fall behind `--shipper.max-catch-up` are recorded as abandoned
  and counted; they stay queryable through the StoreAPI until VictoriaMetrics' retention removes them.
* **Hand-off.** The StoreAPI keeps serving a window for `--shipper.handoff-grace` after its upload (or
  after the creation of the block that covers it), so Store Gateway can sync the block before the
  bridge stops advertising it.
* **Identical chunks during the hand-off.** Chunks are cut per epoch-aligned block window exactly like
  the uploaded blocks (and the export is extended to the whole window for windows already in the
  bucket), with xxhash64 chunk hashes like Store Gateway's. Where the bridge and Store Gateway serve the
  same window, Thanos drops the duplicate chunks instead of deduplicating two overlapping streams, so
  results don't depend on the query's start or on Query Frontend's splitting and caching.

These properties are covered by failure-injection tests in `pkg/shipper`.

### Query sharding

Thanos Query Frontend can split a query into vertical shards. The bridge implements sharding
server-side and advertises `SupportsSharding=true`. Relying on Thanos Query to filter instead is
not safe: for stores without sharding support, Thanos applies the shard filter only to single-series
responses and passes batched responses (`SeriesBatch`) through unfiltered (`pkg/store/proxy_merge.go`
as of v0.42.5), so every shard would receive all series. The hash is the one from Thanos'
`storepb.ShardMatcher`; `make shardcheck` compares both implementations on random inputs.

Query Frontend sends the shards of a query at the same time, and without coordination each shard
would export every matching series from VictoriaMetrics and discard the others' share. The bridge
therefore lets the shards of one query share a single export: the first shard waits up to
`--store.coalesce-wait` for its siblings, and the export routes every series to its shard. Each
request keeps its own sort buffer, sample limit and cancellation.

### Memory

**Bridge.** Samples take a bounded amount of memory: joining a series' fragments keeps up to
`--shipper.coalesce-samples` samples (about 64 MiB), and the sort buffers `--shipper.run-buffer-mb`
(64 MiB) before spilling a run to disk. What grows with the instance is the index: its symbols and
postings grow with label cardinality, not with the number of samples. RSS above the heap is mostly
the index writer's memory-mapped output file (reclaimable page cache).

**VictoriaMetrics.** A plain `/api/v1/export` of a whole window makes VictoriaMetrics group all
series in memory. Window exports therefore stream storage blocks (the native export, or
`reduce_mem_usage` JSON exports as the fallback) and are split by metric name on large instances.
Series() uses the native export as well; with `--store.export-format=json`, it uses plain JSON
exports for exact metric-name selectors (fewer fragments) and `reduce_mem_usage` for broad ones.

Block builds with the default settings (`build-block` with the shipper's automatic export split),
`GOMEMLIMIT=400MiB`, and vmsingle v1.157.0 on the same machine (Apple M1 Pro, 10 cores, 32 GB).
The data is synthetic and Kubernetes-like (`cmd/loadgen`), imported one 2h window at a time. Each
value is from a single run, measured after VictoriaMetrics had already exported one window since
it started (see the first note below). The JSON export is the fallback:

| Series | Samples per 2h window | Export requests | Build time (native / JSON) | Bridge CPU (native / JSON) | Bridge heap peak | Bridge max RSS | VictoriaMetrics CPU (native / JSON) | vmsingle peak RSS (native / JSON) |
|---|---|---|---|---|---|---|---|---|
| 1.5M | 360M (30s interval) | 2 | 17 s / 31 s | 16 s / 29 s | 170 MiB | 310 MiB | 5 s / 38 s | 1.9 / 2.0 GiB |
| 5M | 1.2B (30s interval) | 5 | 56 s / 113 s | 48 s / 99 s | 180 MiB | 515 MiB | 26 s / 125 s | 2.2 / 1.6 GiB |
| 10M | 1.2B (60s interval) | 10 | 95 s / 133 s | 66 s / 117 s | 260 MiB | 865 MiB | 81 s / 158 s | 4.4 / 2.5 GiB |

* **First export after VictoriaMetrics starts.** The first native export is slower while
  VictoriaMetrics warms up: 164 s instead of 95 s for 10M series (VictoriaMetrics CPU 182 s instead
  of 81 s), 68 s instead of 56 s for 5M. Later windows are not affected.
* **vmsingle RSS** includes its caches, which VictoriaMetrics sizes from the available memory (up to
  60% of RAM by default, of 32 GB here). It shows what vmsingle used with plenty of memory, not what
  it needs.
* **Storage blocks spanning several windows.** The native export sends VictoriaMetrics' storage
  blocks whole, and the bridge drops the samples outside the window. When blocks span several
  windows (for example after importing hours of data at once), the bridge decodes more: with blocks
  spanning three windows, the 5M build took 82 s instead of 56 s.

## Compatibility

Tested with:

| Component | Versions |
|---|---|
| VictoriaMetrics single-node, vmalert, vmagent | v1.157.0 |
| VictoriaMetrics cluster (vmselect, vminsert, vmstorage; replication factor 1 and 2) | v1.157.0-cluster |
| VictoriaMetrics native export format (decoded samples bit-identical to the JSON export) | v1.87.0, v1.93.0, v1.102.0, v1.110.0, v1.122.0, v1.157.0, v1.157.0-cluster |
| Thanos Query, Query Frontend, Store Gateway, Compactor | v0.42.4, v0.42.5 |
| Prometheus Operator configuration (`promconfig-sync`) | the `prometheus.yaml.gz` secret format of current releases |

The bridge depends on documented contracts, with one exception, and not on Thanos' or
VictoriaMetrics' Go packages:

* **VictoriaMetrics:** `/api/v1/export` (JSON lines; `null` for staleness markers;
  `reduce_mem_usage`), `/api/v1/export/native` (the exception: VictoriaMetrics' storage block format,
  which it does not document and may change between releases; the decoding is ported from
  VictoriaMetrics, checked in CI against several releases, and the shipper and Series() fall back
  to the JSON export if it fails), `/api/v1/series`, `/api/v1/series/count`, `/api/v1/labels`,
  `/api/v1/label/<name>/values`, `/api/v1/targets`, `/api/v1/metadata` and `/health`; for the
  cluster, the same below `/select/<tenant>/prometheus`, `deny_partial_response` and `isPartial`;
  vmalert's `/api/v1/rules`.
* **Thanos:** the StoreAPI, InfoAPI, Rules, Targets and Metadata protobuf definitions (Go code
  generated from Thanos v0.42.5's `.proto` files with protobuf-go; `make proto` regenerates them),
  the Prometheus TSDB block format with Thanos' `meta.json`, and the object storage layout read by
  Store Gateway and Compactor.
* Go dependencies are limited to `prometheus/prometheus` (TSDB index and chunk writers, labels),
  `thanos-io/objstore` and `klauspost/compress` (zstd, for native exports).

Blocks are standard Thanos blocks: once uploaded, they stay readable whatever happens to the bridge.
Bridge-built blocks pass `thanos tools bucket verify` and go through compaction and downsampling
with a strict compactor (`make e2e`).

Newer Thanos and VictoriaMetrics versions usually keep these contracts (Thanos' protobuf changes are
additive). If one changes, the bridge needs an update; `make smoke` and `make e2e` test the pinned
versions above.

Versioning follows [Semantic Versioning](https://semver.org/). Before 1.0, minor releases may
change flags, metrics and the shipper's state format; [CHANGELOG.md](CHANGELOG.md) lists such
changes with upgrade notes.

## Limitations

* **Rule evaluation.** vmalert evaluates rules with MetricsQL, which computes `rate()` and
  `increase()` differently from PromQL (no extrapolation, the last sample before the window is
  included, and a new series' first sample counts as an increase). Results for busy counters are
  close; sparse counters and short windows differ noticeably. For PromQL semantics, evaluate rules
  through Thanos Query, using Thanos Ruler or vmalert with Thanos Query as its datasource.
* **Native histograms.** VictoriaMetrics does not store Prometheus native histograms
  ([VictoriaMetrics#3733](https://github.com/VictoriaMetrics/VictoriaMetrics/issues/3733)): vmagent
  scrapes classic histograms, and native histograms received via remote write are converted to
  VictoriaMetrics' `vmrange` buckets, which PromQL cannot use. Only classic histograms are supported.
* **Value precision.** VictoriaMetrics stores values with about 12–15 significant digits (relative
  error up to ~1e-12). Values are also not bit-stable over time: they are stored as a decimal
  mantissa with an exponent shared per storage block, so a background merge can change a value by
  an ULP. A block keeps the values as exported at build time.
* **Duplicate timestamps.** VictoriaMetrics keeps several samples with the same timestamp (for
  example a staleness marker for a series with explicit timestamps). The bridge keeps one,
  independent of their order: a value beats a staleness marker, then the larger value wins.
* **Late samples.** Samples arriving after their window has been shipped remain in VictoriaMetrics
  only.
* **Label and series APIs.** VictoriaMetrics' index has day granularity: `SkipChunks` series
  lookups, label names and label values can include series that only have samples earlier the same
  day (Thanos Query's `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/<name>/values`). Data
  queries are not affected.
* **Exemplars.** VictoriaMetrics does not store exemplars; the Exemplars API is not implemented.
* **Targets.** With `-promscrape.dropOriginalLabels` (saves memory with many dropped targets),
  VictoriaMetrics reports neither discovered labels nor dropped targets. Thanos Query's target
  deduplication orders targets by their discovered labels, so targets sharing a scrape URL (e.g. a
  kubelet selected by several Services) may then be listed once per replica.

## Development

```sh
make test         # unit tests
make bench        # benchmarks of chunk encoding, native export decoding and block building
make build        # bin/vm-thanos-bridge and bin/loadgen (synthetic data generator)
make image        # container image for the host architecture
make push REGISTRY=ghcr.io/<you> TAG=<tag>   # multi-arch image
make dist         # release archives for linux/darwin, amd64/arm64, with checksums
make smoke        # Docker + Thanos on PATH: query live samples and shipped blocks (VM_MODE=cluster: vmselect)
make e2e          # Docker: synthetic data → bridge blocks → Thanos compactor → bucket verify
make shardcheck   # compare the sharding hash with Thanos' implementation
make proto        # regenerate pkg/thanospb from a pinned Thanos version
```

`make e2e` ships three days of 20k series as 2h blocks, runs a one-shot Thanos v0.42.4 compactor
that halts on any error (compaction to 8h and 48h blocks, 5m downsampling), verifies the bucket, and
checks that every sample arrived.

To release, move the `Unreleased` entries in [CHANGELOG.md](CHANGELOG.md) under the new version
and push a tag `vX.Y.Z`: the [release workflow](.github/workflows/release.yml) tests, builds the
archives, pushes the multi-arch image to `ghcr.io` and creates the GitHub release with the
changelog section as notes.

[GitHub Actions](https://github.com/Droppers/vm-thanos-bridge/actions/workflows/ci.yml) runs
Go vet, race-enabled tests, and `make smoke` (single-node and cluster) on pull requests and pushes
to `main`.
To run the longer lifecycle test on GitHub, dispatch the CI workflow with `compaction` enabled.

## License

Apache License 2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).

This project is not affiliated with or endorsed by the Thanos, Prometheus or VictoriaMetrics projects.
