# vm-thanos-bridge

**Experimental.** Run VictoriaMetrics instead of Prometheus, and keep Thanos.

`vm-thanos-bridge` plays the role the thanos-sidecar plays for Prometheus, but for a
VictoriaMetrics single-node instance:

* it serves recent data to Thanos Query over the **Thanos StoreAPI/InfoAPI**, and
* it turns every closed 2h window into a **Thanos-compatible TSDB block** and uploads it to
  object storage, where Thanos Store Gateway and Compactor (compaction, downsampling,
  retention) take over.

The idea: Prometheus' in-memory head is most of its memory, while VictoriaMetrics' open-source
single-node version has no object-storage tier and no downsampling. Thanos already provides
those. VictoriaMetrics (vmagent + vmsingle) handles scraping and short-term storage; Thanos
remains the long-term store and the single PromQL query entry point. No Thanos Receive.

```
 targets ──► vmagent ──► vmsingle (short retention, e.g. 2d)
                            ▲ HTTP: /api/v1/export, /series, /labels (localhost)
               ┌────────────┴─────────────┐
               │ vm-thanos-bridge         │  external labels, e.g. prometheus_replica=<pod>
               │  • StoreAPI + InfoAPI    │◄─── Thanos Query (PromQL, dedup) ◄── Grafana
               │  • shipper: closed 2h    │
               │    window → block upload │───► object storage ◄── Store Gateway, Compactor
               └──────────────────────────┘
```

Thanos Query evaluates PromQL itself: the bridge only returns raw samples (the StoreAPI has no
notion of PromQL), so queries through Thanos keep PromQL semantics. VictoriaMetrics' query
language (MetricsQL) is only involved where VictoriaMetrics evaluates queries itself, e.g.
vmalert recording rules (see [Caveats](#caveats)).

## Features

**StoreAPI / InfoAPI** (gRPC, `:10901`)
* `Series`: label matchers are translated to a VictoriaMetrics series selector; matchers on
  external labels are evaluated locally (like the sidecar). Samples come from `/api/v1/export`
  (plain exports for exact `__name__` selectors, `reduce_mem_usage` for broad ones), are re-encoded
  into XOR chunks (≤120 samples), get the external labels, and are streamed **sorted** through an
  external sort with bounded memory (spills to disk). Staleness markers are preserved.
* Without-replica-labels, response batching, `Limit`, and **server-side vertical query sharding**
  (Thanos' hash, cross-checked against Thanos' implementation in `hack/shardcheck`).
* `LabelNames` / `LabelValues` from `/api/v1/labels` and `/api/v1/label/<name>/values`.
* Advertised time range: `now − store.window` (default 6h, like a sidecar serving only recent
  data), extended back to the oldest window that is not reliably in the bucket yet, so a stalled
  shipper never hides data. Never older than `store.retention`.
* Concurrent exports are capped (each one costs vmsingle memory).

**Block shipper**
* 2h windows aligned to the epoch (like Prometheus). A window is built once `end + upload-delay`
  (30m) has passed; late samples within the delay are included.
* Streaming block build with memory bounded by a run buffer, independent of the series count:
  chunks are written as they arrive, `(labels, chunk refs)` records are sorted in spill runs and
  k-way merged into the index. Window exports are split by metric-name hash for large instances.
* `meta.json` with the Thanos section (external labels, resolution 0, source `vm-bridge`); upload
  order chunks → index → meta.json, so Thanos never sees a partial block as complete.
* Guarantees (see `pkg/shipper/shipper_test.go`, with failure injection):
  * **at most one block per window and replica**: the block ULID is persisted before the upload;
    lost upload responses and crashes are reconciled against the bucket (meta.json present →
    shipped; otherwise the partial upload is deleted and the window rebuilt);
  * the start-up bucket scan only counts blocks of this replica, or compactor output for the same
    stream (replica labels removed, or `prometheus_replica="deduped"`), requires full coverage of a
    window, and **fails closed** on unreadable metadata;
  * windows that fall behind `shipper.max-catch-up` are recorded as abandoned and counted, never
    silently skipped; they stay queryable through the StoreAPI until VictoriaMetrics' retention;
  * the StoreAPI keeps serving a window for `shipper.handoff-grace` (30m) after its upload, until
    Store Gateway has synced it.

**Other commands**
* `promconfig-sync`: renders the Prometheus Operator's generated config (gzip) into a vmagent
  scrape config (strips external labels and keys vmagent does not accept), so vmagent scrapes
  exactly the targets an operator-managed Prometheus would.
* `build-block`: one-off block build (and optional upload) for a window, prints JSON stats.

The bridge depends only on documented contracts: the StoreAPI/InfoAPI protobuf (Go code generated
from Thanos' `.proto` files with protobuf-go, `make proto`), the TSDB block and `meta.json`
formats, and the bucket layout. Go dependencies: `prometheus/prometheus` (TSDB index/chunk writers,
labels) and `thanos-io/objstore`. Tested with Thanos v0.42.x and VictoriaMetrics v1.157.0.

## Usage

```text
vm-thanos-bridge run              StoreAPI (:10901) + shipper + /metrics, /-/ready, pprof (:10902)
  --vm.url=http://localhost:8428
  --label=prometheus_replica=$(POD_NAME)   external labels (repeatable)
  --replica-label=prometheus_replica       label(s) Thanos deduplicates on
  --objstore.config-file=...               Thanos objstore config (same format as the sidecar); empty = no shipping
  --store.retention=48h                    VictoriaMetrics retention; never serve older data
  --store.window=6h                        serve at least this far back, plus everything not yet in the bucket
  --store.max-concurrent-series=4          concurrent Series() exports
  --shipper.dir=/data/vmbridge             builds, spill files and shipper state (use a persistent volume)
  --shipper.block-duration=2h --shipper.upload-delay=30m --shipper.max-catch-up=44h
  --shipper.handoff-grace=30m
  --shipper.export-shards=0                0 = auto (~1M series per export request)
vm-thanos-bridge promconfig-sync  --in=prometheus.yaml.gz --out=scrape.yaml [--once]
vm-thanos-bridge build-block      --vm.url=... --mint=... --maxt=... --label=... [--objstore.config-file=...]
```

Run it as a sidecar next to vmsingle (one vmagent + vmsingle + bridge per replica, each replica
with its own `prometheus_replica`), and add the bridge to Thanos Query like a sidecar
(`--endpoint=<pod>:10901`, or DNS SRV discovery of a headless service). Give vmsingle a
`-retentionPeriod` a bit longer than `--store.retention`, and keep `--shipper.max-catch-up` below it.

Useful metrics: `vmbridge_shipper_oldest_unshipped_window_age_seconds` (alert well before
max-catch-up), `vmbridge_shipper_windows_total{result}` (`uploaded`, `empty`, `covered`, `failed`,
`abandoned`, `recovered`), `vmbridge_store_requests_total`, `vmbridge_store_series_waiting`,
`vmbridge_store_sort_spill_runs_total`.

## Build and test

```sh
make test         # unit tests
make build        # bin/vm-thanos-bridge, bin/loadgen
make image        # local image for the host architecture
make push REGISTRY=ghcr.io/<you> TAG=x
make shardcheck   # sharding hash vs Thanos' implementation (200k random cases)
make e2e          # needs docker: synthetic data → bridge blocks → Thanos compactor → bucket verify
make proto        # regenerate pkg/thanospb from a pinned Thanos version
```

`make e2e` ships 3 days × 20k series as 2h blocks, runs a strict one-shot Thanos v0.42.4 compactor
(compaction to 8h/48h, 5m downsampling, no `--debug.accept-malformed-index`) and `thanos tools bucket
verify`; the sample count must match exactly.

## Scale (bridge only, laptop, synthetic data with realistic label cardinality, GOMEMLIMIT=400MiB)

| series | samples / 2h window | export | build time | bridge heap peak | bridge max RSS | vmsingle peak during export |
|---|---|---|---|---|---|---|
| 1.5M | 360M | 1 request | 56 s | 138 MiB | 232 MiB | — |
| 5M | 1.2B | 1 request, reduce_mem_usage | 264 s | 140 MiB | 540 MiB | 1.43 GiB |
| 10M | 1.2B (60s interval) | 10 shards | 676 s | 254 MiB | 792 MiB | 2.19 GiB |

RSS above heap is mostly the index writer's mmap of its own file (reclaimable page cache). Bridge
memory depends on label cardinality (index symbols and postings), not on the number of samples.
A plain `/api/v1/export` of a whole window makes VictoriaMetrics group all series in memory, which
is why window exports use `reduce_mem_usage` and metric-name sharding.

## Caveats

* **Recording rules / alerts in vmalert use MetricsQL.** Measured on the same samples, everything
  matched PromQL except `rate()`/`increase()`: MetricsQL does not extrapolate, includes the last
  sample before the window, and counts a new series' first sample. Busy counters: totals are the
  same; sparse counters and short windows (`[1m]` with 30s scrapes) differ noticeably. MetricsQL's
  `rate_prometheus`/`increase_prometheus` do not close the gap (still no extrapolation). For PromQL
  rule semantics, evaluate rules through Thanos Query (Thanos Ruler, or vmalert with Thanos Query
  as its datasource).
* **Native histograms**: VictoriaMetrics does not store Prometheus native histograms (it converts
  them to its own `vmrange` buckets on remote-write ingestion, and vmagent cannot scrape them;
  [VictoriaMetrics#3733](https://github.com/VictoriaMetrics/VictoriaMetrics/issues/3733)). PromQL
  cannot use `vmrange` buckets, so this setup is limited to classic histograms.
* VictoriaMetrics keeps ~12–15 significant digits per value (relative error ≤ ~1e-12); staleness
  markers pass through intact. After a vmagent restart, series that vanished while it was down get
  no staleness markers (the same as after a Prometheus restart).
* Samples arriving after a window was shipped stay in VictoriaMetrics only.
* Not provided (the sidecar has them): metadata, exemplars, targets and rules APIs.

## Findings along the way

* **Thanos Query does not apply the query-sharding filter to batched responses** of stores that
  advertise `SupportsSharding=false` (`pkg/store/proxy_merge.go` only checks single-series
  responses, as of v0.42.5). Every query-frontend shard then receives all series and the merged
  result silently loses or mixes samples. The bridge therefore shards server-side.
* Thanos' penalty-based deduplication can drop up to two samples of sparse series (e.g. 3m recording
  rules) where a live store and Store Gateway blocks overlap; this happens with the sidecar too.

## License

Apache License 2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE). Not affiliated with the Thanos,
Prometheus or VictoriaMetrics projects.
