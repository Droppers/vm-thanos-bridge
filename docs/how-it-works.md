# How it works

The bridge does for VictoriaMetrics what the Thanos sidecar does for Prometheus:

- **It serves recent data** to Thanos Query over the Thanos StoreAPI and InfoAPI.
- **It ships blocks.** Every closed time window (2 hours by default) becomes a Thanos-compatible TSDB
  block in object storage, where Store Gateway and Compactor take over.
- **It serves rules, alerts, scrape targets, and metric metadata** over the Thanos Rules, Targets, and
  Metadata APIs, so Thanos Query's `/api/v1/rules`, `/alerts`, `/targets`, and `/metadata` keep
  working, as do Grafana's metric browser and data source rules.

Thanos Query evaluates PromQL itself and only asks the bridge for raw samples, exactly as it does with
a sidecar. Query results therefore follow PromQL semantics, not MetricsQL.

## Serving recent data

### Series

A `Series()` request from Thanos Query goes through these steps:

1. **Matchers become a selector.** Label matchers become a VictoriaMetrics series selector. Matchers
   on the bridge's external labels (such as `prometheus_replica`) are evaluated by the bridge, because
   VictoriaMetrics doesn't store them.
2. **The bridge limits concurrent work.** At most `--store.max-concurrent-series` exports run at once
   (4 by default), which bounds the load and memory on VictoriaMetrics. Exports waiting for a slot
   show up in `vmbridge_store_series_waiting`.
3. **VictoriaMetrics exports the samples.** By default the bridge uses the native export
   (`/api/v1/export/native`): VictoriaMetrics sends its storage blocks as they are on disk, and the
   bridge decodes them without parsing text. If a native export can't be decoded, the bridge switches
   to the JSON export (`/api/v1/export`) and keeps using it
   (`vmbridge_store_native_export_fallbacks_total`).
4. **Samples are trimmed and re-encoded.** Samples outside the requested range are dropped (during
   a [hand-off](#hand-off-to-store-gateway), the range is first extended to whole windows), and a
   series' fragments are joined. Samples are then encoded into Prometheus XOR chunks of at most 120
   samples. Chunks are cut at the same epoch-aligned window boundaries as the shipped blocks, so the
   bridge and Store Gateway can produce identical chunks when they have the same samples (see
   [Hand-off to Store Gateway](#hand-off-to-store-gateway)).
5. **Series are sorted and streamed.** The external labels are added, and series are sorted by labels
   and streamed back. Sorting uses up to `--store.sort-buffer-mb` (64 MiB) per call and spills to
   `--store.tmp-dir` beyond that, so a large result doesn't need to fit in memory. Small results never
   touch the disk.

Staleness markers are preserved. A call that would read more than `--store.max-samples` samples (50
million by default) fails instead of exhausting memory.

The bridge supports response batching, `WithoutReplicaLabels`, `Limit`, `SkipChunks`, and vertical
query sharding.

### Label names and values

`LabelNames` and `LabelValues` use VictoriaMetrics' `/api/v1/labels` and
`/api/v1/label/<name>/values`, plus the bridge's external labels. VictoriaMetrics' index has day
granularity, so these can include labels from series that only had samples earlier the same day. See
[Compatibility and limitations](compatibility.md#label-and-series-lookups).

### Advertised time range

The bridge tells Thanos Query which time range it serves, and Thanos Query only sends it requests
that overlap that range. The range starts at the earliest of:

- `now − --store.window` (6 hours by default), and
- the start of the oldest window that isn't yet reliably queryable from the bucket
  (`vmbridge_shipper_storeapi_window_start_timestamp_seconds`).

It never starts earlier than `now − --store.retention`. Without object storage, shipping is disabled
and the bridge serves its full retention.

With the default, queries for the last 6 hours always include the bridge, and older queries go to
Store Gateway unless their data hasn't been shipped yet. `--store.window=1m` limits the bridge to
data that isn't in the bucket yet. That means the least overlap with Store Gateway and the fewest
exports from VictoriaMetrics. See [Configuration](configuration.md#serving-queries) for the trade-off.

### Query sharding

Thanos Query Frontend can split a query into vertical shards. The bridge implements sharding on its
side and advertises `SupportsSharding=true`.

Leaving the filtering to Thanos Query isn't safe. For stores without sharding support, Thanos applies
the shard filter only to single-series responses and passes batched responses (`SeriesBatch`)
through unfiltered (`pkg/store/proxy_merge.go` as of v0.42.5), so every shard would receive all
series. The bridge uses the same hash as Thanos' `storepb.ShardMatcher`, and `make shardcheck`
compares both implementations on random inputs.

Query Frontend sends the shards of a query at the same time. Without coordination, each shard would
export every matching series from VictoriaMetrics and discard everything outside its share. Instead,
the shards of one query share a single export: the first shard waits up to `--store.coalesce-wait`
(100 ms) for its siblings, and the export routes every series to its shard. Each request keeps its
own sort buffer, sample limit, and cancellation. `vmbridge_store_coalesced_requests_total` counts the
requests served this way.

## Rules, alerts, targets, and metadata

These Thanos APIs are proxied from VictoriaMetrics' components, like the sidecar proxies them from
Prometheus:

| Thanos API | Source | Flag |
|---|---|---|
| Rules (rules and alerts) | vmalert's `/api/v1/rules` | `--rules.url` (disabled when empty) |
| Targets | `/api/v1/targets` of vmsingle or vmagent | `--targets.url` (defaults to `--vm.url`; disabled for vmselect, which has no targets API) |
| Metadata | `/api/v1/metadata` | `--metadata.url` (defaults to `--vm.url`) |

Set `--targets.url` or `--metadata.url` to `none` to disable that API. `vmbridge_sidecar_api_requests_total` counts requests by API
and result.

## Building and shipping blocks

### Windows and timing

Windows are aligned to the Unix epoch, like Prometheus blocks: with 2-hour blocks, they run from
00:00 to 02:00 UTC, 02:00 to 04:00, and so on. A window is built once its end plus
`--shipper.upload-delay` (30 minutes) has passed, so moderately late samples are still included.

With several replicas, `--shipper.stagger-per-ordinal` adds a delay per StatefulSet ordinal (the
trailing `-N` of `$POD_NAME`, or of the hostname), so the replicas don't build at the same time. For
example, with `--shipper.stagger-per-ordinal=30m`, the 10:00–12:00 UTC window is built at about
12:30 by replica 0 and 13:00 by replica 1.

The shipper checks for closed windows every `--shipper.interval` (1 minute). Windows older than
`--shipper.max-catch-up` (44 hours) are never built: VictoriaMetrics might not have all of their data
anymore. Such windows are counted as abandoned and stay queryable through the bridge until
VictoriaMetrics' retention removes them.

### Reading a window

Windows are read with the native export by default (`--shipper.export-format`). The native format
takes much less CPU than JSON on both sides, but VictoriaMetrics doesn't formally document it. Every
block is validated while decoding. If a native export can't be decoded, or the endpoint is missing,
the window is built again from the JSON export (with `reduce_mem_usage`), and JSON is used from then
on (`vmbridge_shipper_native_export_fallbacks_total`).

Each build streams all series in the window without consulting a metric-name listing, which
VictoriaMetrics can silently cap. If an export fails, the builder discards the incomplete result
and the shipper does not mark the window as uploaded.

Both export formats stream storage blocks, so a series arrives in several fragments, mostly right
after each other. The bridge joins them before encoding, holding up to `--shipper.coalesce-samples`
samples (2Mi, 32 MiB, by default) for this. Fragments that arrive later are merged during the sort. The
resulting block is the same either way.

### Writing the block

Blocks are built as a stream:

1. Chunks are encoded as series arrive.
2. They're buffered up to `--shipper.run-buffer-mb` (64 MiB), sorted by labels, and spilled to disk
   as sorted runs.
3. The runs are merged into the block's chunk files and index.

Memory doesn't grow with the number of samples. See [Performance and sizing](performance.md#block-builds).

Each block has a `meta.json` with a Thanos section: the external labels, resolution 0, and source
`vm-bridge`. Files are uploaded chunks first and `meta.json` last, so Thanos never treats a partially
uploaded block as complete. The blocks are standard Thanos blocks: Store Gateway and Compactor keep
working with them if you stop running the bridge.

### Hand-off to Store Gateway

After a window is uploaded, the bridge keeps serving it for `--shipper.handoff-grace` (30 minutes).
This gives Store Gateway time to load the block. Thanos Store Gateway checks the bucket every 15
minutes by default (`--sync-block-duration`), and Thanos Query then has to notice the bridge's new
time range.

During the hand-off, both the bridge and Store Gateway can serve the window. For windows this
shipper uploaded, the bridge extends exports to the whole window and cuts chunks at the same
boundaries as the uploaded block. With unchanged samples, the chunks and their hashes match, and
Thanos Query drops the duplicates. Late writes or changes from storage merges can make the chunks
differ; then Thanos Query handles the overlap normally. Existing blocks that merely cover the same
time range, such as replica-deduplicated compactor output, don't establish matching chunk boundaries.

### Shipping guarantees

- **At most one block per window and replica.** The block's ULID is saved before the upload starts,
  and a failed upload is retried with the same block, so a retry can't create a second block. Before
  a window is ever built again, the shipper checks the bucket: a block with `meta.json` counts as
  shipped, and anything else is deleted as a partial upload. While the bucket can't be reached,
  nothing is rebuilt.
- **Interrupted uploads resume.** A built block stays in `--shipper.dir` until it's uploaded, also
  across restarts. After a crash or restart, the upload continues with the same block if it's complete
  and still matches the window and external labels, and files an earlier attempt stored completely
  aren't uploaded again (`vmbridge_shipper_upload_resumed_bytes_total`). On shutdown, an upload in
  progress can finish first (`--shipper.shutdown-upload-timeout`). An interrupted build starts over.
- **Backoff instead of busy retries.** Failed windows back off exponentially, up to
  `--shipper.max-backoff`. An object storage error pauses the whole shipper, so an outage neither
  re-exports every pending window from VictoriaMetrics again and again nor fills the disk with built
  blocks.
- **Overlap checks.** On start, and again before it ships a window late, the shipper scans the bucket
  (`--shipper.scan-bucket`). Only blocks of its own replica, or blocks Compactor produced from them
  (replica labels removed, or `prometheus_replica="deduped"`), count as coverage. Blocks marked for
  deletion don't, and a window must be covered completely to be skipped. If a block with the same
  external labels only partly covers a window, the shipper logs its ULID and leaves that window
  queryable from VictoriaMetrics rather than writing an overlapping block. Resolve the overlap and
  restart the shipper to rescan.
  The scan fails closed: if metadata or deletion markers can't be read, shipping pauses.
- **Compactor can close a gap.** If a window fails while newer ones ship, Compactor merges the blocks
  around it into one block whose time range includes the missing window. The shipper compares that
  block's sources with the blocks it uploaded, so it doesn't take the window for shipped. It doesn't
  upload the window either, because Compactor halts on overlapping blocks. It records the window as
  abandoned instead. Compactor ignores new blocks for a while (`--consistency-delay`), so it can also
  merge around a late block that was just uploaded. Once Compactor can merge a range, the shipper
  therefore waits at least 4 hours for the result before it ships a missing window in that range. A
  Compactor that takes longer, or that starts again at that moment, can still end up with an overlap.
  Blocks deduplicated from several replicas are the exception: Compactor then uses vertical
  compaction, which merges overlaps, so the late window is shipped right away.
- **Durable state.** The shipper's state is written with fsync and copy-on-write: the in-memory state
  only changes after a successful write. An unusable state file (corrupt, or from a newer version) is
  moved aside, and the shipper recovers from the bucket scan. The state belongs to one stream: its
  bucket and prefix, through a marker object under `vmbridge-state/`, its external labels, and its
  block duration. The bridge refuses to start with state from an older version or from a different
  stream, and leaves the file untouched. If the marker is missing from the bucket, shipping pauses.
  See [Configuration](configuration.md#building-and-shipping-blocks).
- **No silent gaps.** The first window is saved when the bridge first starts, so windows that close
  before it can use the bucket are shipped too. Windows that can't be shipped any more are recorded as
  abandoned and counted in `vmbridge_shipper_windows_total{result="abandoned"}`, including those that
  VictoriaMetrics' retention removed during a long downtime.

Failure-injection tests in `pkg/shipper` cover these properties.

## Scrape configuration from the Prometheus Operator

`vm-thanos-bridge promconfig-sync` turns the configuration the Prometheus Operator generates for a
`Prometheus` resource into a scrape configuration for vmsingle (`-promscrape.config`) or vmagent.
VictoriaMetrics then scrapes the same targets, with the same relabeling, as Prometheus would: all
`ServiceMonitor`, `PodMonitor`, `Probe`, and `ScrapeConfig` resources keep working. See
[Commands](commands.md#promconfig-sync).
