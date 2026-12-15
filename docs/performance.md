# Performance and sizing

The bridge has two workloads:

- **Queries.** Thanos Query sends one `Series()` call per selector of a query to each replica whose
  time range overlaps it. VictoriaMetrics exports the raw samples, and the bridge decodes them,
  re-encodes them into Prometheus chunks, sorts them, and sends them back.
- **Block builds.** Once per window and replica, every 2 hours by default, the bridge exports the
  whole window and writes it as a block.

The numbers below are single measurements of specific setups, meant as orientation rather than
guarantees.

## Queries

### Alerting queries

Alert rules typically run many short instant queries over the last 5 minutes to an hour. To measure
that load, 1,042 real Grafana alert queries were replayed through Thanos Query at a fixed rate.

| Setup | `Series()` calls per second | Bridge CPU per `Series()` call | Bridge CPU |
|---|---|---|---|
| Two replicas on 4-core cloud VMs shared with other workloads, 1.5M active series | 26 to 68 per replica | 1.2 to 1.5 ms | 0.08 cores per replica at 68 calls/s |
| One replica on an Apple M1 Pro, with 2 hours of the same data | 56 | 0.9 ms | 0.05 cores |

- **Latency** through Thanos Query stayed at a p99 of 0.12 to 0.16 seconds at 44 to 55 queries per
  second.
- **VictoriaMetrics' CPU** didn't measurably change between no queries and 70 calls per second:
  exports of a few series for a short range are cheap.
- **Most of the bridge's remaining CPU per call** is the fixed cost of one HTTP request to
  VictoriaMetrics and one gRPC response, spent in the kernel and the Go scheduler.

### Dashboards

Range queries over long periods or many series cost much more per call: the bridge decodes and
re-encodes every sample it reads, and VictoriaMetrics reads them from disk. To keep that load down:

- **Keep long-range queries on Store Gateway** with a small `--store.window`, such as `1m`. The bridge
  then only serves what isn't in the bucket yet (see [Configuration](configuration.md#serving-queries)).
- **Limit concurrent exports** with `--store.max-concurrent-series` (4 by default). Queries beyond
  that wait instead of piling up work on VictoriaMetrics.
- **Put Query Frontend in front of Thanos Query.** Its results cache avoids repeating work, and the
  shards of a vertically sharded query share a single export (see
  [Query sharding](how-it-works.md#query-sharding)).

## Block builds

### Memory

**Bridge.** Samples take a bounded amount of memory during a build:

- joining a series' fragments holds up to `--shipper.coalesce-samples` samples (2Mi, 32 MiB, by default), and
- the sort buffers `--shipper.run-buffer-mb` (64 MiB) before spilling a run to disk.

What grows with the instance is the index: its symbols and postings grow with label cardinality,
not with the number of samples. RSS above the Go heap is mostly the index writer's memory-mapped
output file, which is reclaimable page cache.

**VictoriaMetrics.** A plain `/api/v1/export` of a whole window makes VictoriaMetrics group all
series in memory. Window exports therefore stream storage blocks, either with the native export or,
as the fallback, with `reduce_mem_usage` JSON exports, in one request per window.

### Measurements

In a two-replica deployment with 1.4 to 1.6 million series and about 390 million samples per 2-hour
window, on 4-core cloud VMs shared with other workloads, each build:

- took 1.5 to 4 minutes,
- used 40 to 90 CPU-seconds in the bridge, at up to about 0.6 cores,
- peaked at 290 to 340 MiB RSS in the bridge, and
- raised vmsingle's CPU from about 0.6 cores to 1.2 to 1.4 cores while it exported.

With synthetic, Kubernetes-like data (`cmd/loadgen`), imported one 2-hour window at a time, and
`build-block` with `GOMEMLIMIT=400MiB`, and vmsingle v1.157.0 on the same machine (Apple M1 Pro, 10
cores, 32 GB). These numbers are from v0.1.0, which split each window export into requests of about a
million series (the *Export requests* column); since 0.1.1, a window is exported in one request. Each
value is from a single run, after VictoriaMetrics had already exported one window since it started.
JSON is the fallback format:

| Series | Samples per 2h window | Export requests | Build time (native / JSON) | Bridge CPU (native / JSON) | Bridge heap peak | Bridge max RSS | VictoriaMetrics CPU (native / JSON) | vmsingle peak RSS (native / JSON) |
|---|---|---|---|---|---|---|---|---|
| 1.5M | 360M (30s interval) | 2 | 17 s / 31 s | 16 s / 29 s | 170 MiB | 310 MiB | 5 s / 38 s | 1.9 / 2.0 GiB |
| 5M | 1.2B (30s interval) | 5 | 56 s / 113 s | 48 s / 99 s | 180 MiB | 515 MiB | 26 s / 125 s | 2.2 / 1.6 GiB |
| 10M | 1.2B (60s interval) | 10 | 95 s / 133 s | 66 s / 117 s | 260 MiB | 865 MiB | 81 s / 158 s | 4.4 / 2.5 GiB |

- **The first export after VictoriaMetrics starts is slower** while VictoriaMetrics warms up: 164
  seconds instead of 95 for 10M series (VictoriaMetrics CPU 182 seconds instead of 81), and 68
  seconds instead of 56 for 5M. Later windows aren't affected.
- **vmsingle's RSS includes its caches,** which VictoriaMetrics sizes from the available memory (up to
  60% of RAM by default, of 32 GB here). The table shows what vmsingle used with plenty of memory,
  not what it needs.
- **Storage blocks spanning several windows cost more.** The native export sends VictoriaMetrics'
  storage blocks whole, and the bridge drops the samples outside the window. When blocks span several
  windows, for example after importing hours of data at once, the bridge decodes more: with blocks
  spanning three windows, the 5M build took 82 seconds instead of 56.

## Sizing

**CPU.** The bridge is idle most of the time. Plan for about 1 to 1.5 ms of CPU per `Series()` call
from queries, plus a burst of about half a core for a few minutes per window during builds at 1.5
million series. The Kubernetes example requests 50m CPU and sets no CPU limit, so builds can use
spare capacity.

**Memory.** At 1.5 million series, the bridge peaked at about 300 to 350 MiB RSS during builds. The
Kubernetes example requests 256 MiB, sets a 1 GiB limit, and sets `GOMEMLIMIT=400MiB`. Larger
instances need more for the index; check `process_resident_memory_bytes` during builds.

**Disk for `--shipper.dir`.** During a build, the directory holds:

- the sorted runs spilled during the export, which contain the encoded chunks,
- the block's chunk files, which are preallocated in segments of 512 MiB and truncated at the end,
- the block's index, and
- while an upload is retried, the finished block.

In one measurement with real data, a block took 1.7 bytes per sample, half of it chunks and half
index. The index share grows with the number of series. As a starting point, allow three times the
expected block size plus 1 GiB, and add room for the spill files of large queries
(`--store.tmp-dir`).

## Tuning

| Goal | Setting |
|---|---|
| Fewer queries reaching VictoriaMetrics | A smaller `--store.window`, such as `1m` |
| Less concurrent load on VictoriaMetrics from queries | A lower `--store.max-concurrent-series` |
| Less waiting for export slots | A higher `--store.max-concurrent-series` |
| Fewer spills for large query results | A higher `--store.sort-buffer-mb` |
| Replicas not building at the same time | `--shipper.stagger-per-ordinal=30m` |
| Fewer fragments to sort on VictoriaMetrics instances with many CPUs | A higher `--shipper.coalesce-samples` |
| Fewer spilled runs during builds | A higher `--shipper.run-buffer-mb` |

To profile the bridge, enable `--http.enable-pprof` while you investigate, or profile a single build
with `build-block --cpu-profile` and `--heap-profile`.
