# Configuration

This page covers every flag of `vm-thanos-bridge run`, grouped by topic, and how they work together.
For the other commands, see [Commands](commands.md).

- [VictoriaMetrics](#victoriametrics)
- [External labels and replicas](#external-labels-and-replicas)
- [Retention and timing](#retention-and-timing)
- [Serving queries](#serving-queries)
- [Building and shipping blocks](#building-and-shipping-blocks)
- [Rules, targets, and metadata](#rules-targets-and-metadata)
- [Network and TLS](#network-and-tls)
- [High availability](#high-availability)
- [VictoriaMetrics cluster](#victoriametrics-cluster)
- [Running on Kubernetes](#running-on-kubernetes)

## VictoriaMetrics

| Flag | Default | Description |
|---|---|---|
| `--vm.url` | `http://localhost:8428` | VictoriaMetrics single-node, or `vmselect` including the tenant, such as `http://vmselect:8481/select/0/prometheus` |
| `--vm.timeout` | `30m` | HTTP timeout for VictoriaMetrics requests. Window exports can take minutes on large instances |

The bridge only reads from VictoriaMetrics. It uses the export, series, label, targets,
metadata, and health endpoints (see [Compatibility](compatibility.md#what-the-bridge-relies-on)).
If a proxy sits in front of VictoriaMetrics, it must allow those paths.

The shipper streams all series for a window in one request. VictoriaMetrics' export limits must
allow that request. If an export hits `-search.maxExportSeries` or `-search.maxExportDuration`,
the window build fails rather than uploading an incomplete block. With the native format,
VictoriaMetrics' error message arrives inside the stream and can't be decoded, so the bridge also
retries the window with JSON and keeps using JSON until it restarts. See
[Troubleshooting](monitoring.md#troubleshooting).

## External labels and replicas

| Flag | Default | Description |
|---|---|---|
| `--label` | | External label `name=value`. Repeatable; at least one is required |
| `--replica-label` | `prometheus_replica` | External label Thanos deduplicates on. Repeatable |

External labels identify the bridge's data in Thanos, like a Prometheus `external_labels` section.
The bridge adds them to every series it serves and to every block it ships. VictoriaMetrics itself
doesn't store them: if your scrape config sets external labels, remove them (`promconfig-sync` does
this for you).

Every replica needs the same external labels except the replica label, which must be unique per
replica. On Kubernetes, use the pod name: `--label=prometheus_replica=$(POD_NAME)`.

`--replica-label` names the external labels that Compactor removes when it deduplicates replicas.
The shipper uses it to recognize deduplicated blocks, and the StoreAPI only removes labels from
this list when Thanos requests `WithoutReplicaLabels`. Keep it the same as Compactor's
`--deduplication.replica-label` and Thanos Query's `--query.replica-label`.

## Retention and timing

| Flag | Default | Description |
|---|---|---|
| `--store.retention` | `48h` | How far back VictoriaMetrics keeps data. The bridge never serves or builds anything older |
| `--shipper.block-duration` | `2h` | Window (block) size |
| `--shipper.upload-delay` | `30m` | How long to wait after a window closes before building it |
| `--shipper.stagger-per-ordinal` | `0` | Extra upload delay per replica ordinal (the trailing `-N` of `$POD_NAME` or the hostname) |
| `--shipper.max-catch-up` | `44h` | Never build windows older than this. `0` = no limit besides `--store.retention` |
| `--shipper.handoff-grace` | `30m` | Keep serving a window through the StoreAPI for this long after its upload |
| `--shipper.initial-backfill` | `0` | On first start, also ship windows this far back |

These settings depend on each other:

- **VictoriaMetrics must keep data longer than the bridge expects.** Set VictoriaMetrics'
  `-retentionPeriod` longer than `--store.retention`. The Kubernetes example keeps 3 days in
  VictoriaMetrics, with `--store.retention=48h`.
- **A window must be built while VictoriaMetrics still has all of it.** The catch-up period, the
  block duration, and the upload delay, including the stagger of the highest replica, must add up to
  less than `--store.retention`. With object storage configured, the bridge refuses to start
  otherwise; `--shipper.max-catch-up=0` turns this check off. With the defaults, that's
  44h + 2h + 30m = 46h30m. Two replicas with a 30-minute stagger need 47h on replica 1. A fourth
  replica (ordinal 3, stagger 1h30m) would reach 48h and refuse to start.
- **The hand-off must outlast Store Gateway's sync.** Store Gateway checks the bucket every 15
  minutes by default (`--sync-block-duration`). Keep `--shipper.handoff-grace` above that, plus a few
  minutes for Thanos Query to notice the bridge's new time range. Otherwise queries can briefly miss
  a window after it's uploaded.

**Late samples.** Samples that arrive after their window has shipped stay in VictoriaMetrics only,
until its retention removes them. If your targets often deliver late (for example, through a queue),
increase `--shipper.upload-delay`. A longer delay also means the bridge serves more data from
VictoriaMetrics before handing it off.

**Block duration.** Keep 2 hours in production. That's what Prometheus and the Thanos sidecar
produce, so Compactor treats the blocks like sidecar blocks. The [Compose example](../examples/docker-compose)
uses 10-minute blocks so you see results quickly.

**Backfill.** `--shipper.initial-backfill` only applies on the first start, when the bridge has no
state yet. It ships windows that were already in VictoriaMetrics, within `--shipper.max-catch-up`.
For older data, or for a one-off backfill, use [`build-block`](commands.md#build-block).

## Serving queries

| Flag | Default | Description |
|---|---|---|
| `--store.window` | `6h` | Serve at least this far back, plus everything not yet in the bucket. `0` serves the full retention |
| `--store.max-samples` | `50000000` | Maximum samples per `Series()` call (`0` = unlimited) |
| `--store.max-concurrent-series` | `4` | Concurrent `Series()` exports from VictoriaMetrics |
| `--store.coalesce-wait` | `100ms` | How long the shards of a sharded query wait for each other to share one export |
| `--store.sort-buffer-mb` | `64` | In-memory sort budget per `Series()` call, in MiB, before spilling to disk |
| `--store.tmp-dir` | `<shipper.dir>/store-tmp` | Directory for spilling large `Series()` results to disk. The bridge uses and empties only its `vmbridge-store` subdirectory |
| `--store.export-format` | `native` | `native` (`/api/v1/export/native`, falls back to `json` if it can't be decoded) or `json` (`/api/v1/export`) |
| `--store.export-reduce-mem` | `false` | With `--store.export-format=json`: use `reduce_mem_usage` exports for every `Series()` call |

**`--store.window`** decides which queries reach VictoriaMetrics (see
[Advertised time range](how-it-works.md#advertised-time-range)):

- **`6h` (the default)** keeps recent queries on the bridge even after their data is in the bucket,
  similar to a sidecar.
- **A small value, such as `1m`,** serves only what isn't reliably in the bucket yet. Queries reach
  VictoriaMetrics only for their most recent part, which means the fewest exports and the least
  overlap with Store Gateway. Everything older depends on Store Gateway being up to date.
- **`0`** serves the full retention. Every query that overlaps the last `--store.retention` reaches
  VictoriaMetrics, even when the data is also in the bucket.

**`--store.max-concurrent-series`** limits how many exports VictoriaMetrics runs for queries at once.
Requests beyond the limit wait (`vmbridge_store_series_waiting`). Raise it if requests often wait
and VictoriaMetrics has CPU to spare; lower it to protect VictoriaMetrics' memory during heavy
dashboard loads.

**`--store.max-samples`** makes a `Series()` call fail once it reads more samples than this, instead
of exhausting memory. Thanos Query then returns an error for the query, or a warning if partial
responses are allowed.

Label-only `Series()` calls (`SkipChunks`) stream label sets into the same spillable sort buffer.

**`--store.export-format`**: the native export takes less CPU on both sides. With `json`, the bridge
uses plain exports for selectors with an exact metric name, which return fewer fragments, and
`reduce_mem_usage` exports for broad selectors. `--store.export-reduce-mem` uses `reduce_mem_usage`
for every call: VictoriaMetrics' memory stays flat, but live series take about six times more data.

## Building and shipping blocks

| Flag | Default | Description |
|---|---|---|
| `--objstore.config-file` | | Thanos object storage configuration. Shipping is disabled when empty |
| `--objstore.config` | | The same, as inline YAML. Ignored when `--objstore.config-file` is set |
| `--shipper.dir` | `/data/vmbridge` | Working directory for block builds, shipper state, and (by default) query spill files. Use persistent storage |
| `--shipper.interval` | `1m` | How often to look for closed windows |
| `--shipper.max-backoff` | `30m` | Maximum retry backoff after failed windows or object storage errors |
| `--shipper.scan-bucket` | `true` | Scan the bucket for existing coverage and overlapping blocks, on startup and before shipping a window late. Without it, a window that ships late can overlap a compacted block, which halts Compactor |
| `--shipper.shutdown-upload-timeout` | `5m` | On shutdown, let an upload in progress finish for up to this long. `0` aborts it, and a second signal stops right away |
| `--shipper.export-format` | `native` | `native` (falls back to `json` if it can't be decoded) or `json` (`/api/v1/export` with `reduce_mem_usage`) |
| `--shipper.coalesce-samples` | `0` | Samples kept to join a series' fragments before encoding. `0` = 2Mi samples (32 MiB); negative = off |
| `--shipper.run-buffer-mb` | `64` | Build memory, in MiB, before a sorted run is spilled to disk |

**Rotating credentials?** Keep your existing `--shipper.dir` when the bucket and prefix stay the same.

**Changing the bucket, its prefix, external labels, or block duration?** Stop the old shipper and
start with a new `--shipper.dir`. Keep `--shipper.scan-bucket` enabled if the destination already
has blocks. When changing block duration, don't backfill time ranges that already have blocks for
the same labels.

**Using restricted bucket permissions or automatic expiration?** Let the bridge read and write
`vmbridge-state/` under the configured bucket prefix, and exclude those files from expiration.
The bridge creates the file itself. If it can't find the file on restart, it pauses shipping;
check that you're pointing at the original bucket and prefix. If the file was deleted, restore it
from backup or start with a new `--shipper.dir` and bucket scanning enabled.

**Object storage.** The configuration uses the same format as the Thanos sidecar and Store Gateway
([thanos-io/objstore](https://thanos.io/tip/thanos/storage.md)), and must point at the same bucket
as Store Gateway and Compactor. For example:

```yaml
type: S3
config:
  bucket: thanos
  endpoint: s3.eu-west-1.amazonaws.com
```

The bridge needs to list, read, and write objects, and to delete its own partial uploads.

**`--shipper.dir`** holds the shipper's state, blocks that are being built or waiting for upload, and
the spill files of large queries. Keep it on persistent storage: the state lets the bridge resume
uploads and avoid duplicate blocks after a restart.

- **If the state file is unusable** (corrupt, or from a newer version), the bridge moves it aside,
  scans the bucket, and ships every window within `--shipper.max-catch-up` that's missing from it.
  With `--shipper.scan-bucket=false`, it starts as it does the first time instead. If a compacted
  block has fewer source blocks than windows with data, there's no telling which window is missing
  from it, and the bridge reports all of them as abandoned. Deduplicated blocks don't show whether
  they have this replica's data, so the bridge ships those windows again and Compactor merges them.
- **If the directory is lost entirely,** the bridge starts as it does the first time: it only ships
  windows that close from then on. To ship the windows it hadn't uploaded yet, start it once with
  `--shipper.initial-backfill` covering them. The bucket scan keeps it from uploading windows that
  are already there. Windows inside a deduplicated block count as shipped, even if that block only
  has the other replica's data.

**Shutdown.** `--shipper.shutdown-upload-timeout` only helps if the process gets that much time.
On Kubernetes, set `terminationGracePeriodSeconds` above it. The Kubernetes example uses 330 seconds
for the 5-minute default.

**`--shipper.coalesce-samples`.** VictoriaMetrics' export workers interleave a series' fragments in
1 MiB batches each, so instances with many CPUs spread fragments further apart. A larger budget lets
the bridge join more of them before encoding, which makes the sort cheaper.

## Rules, targets, and metadata

| Flag | Default | Description |
|---|---|---|
| `--rules.url` | | vmalert URL for the Thanos Rules API (rules and alerts). Disabled when empty |
| `--targets.url` | `--vm.url` | URL serving `/api/v1/targets` for the Thanos Targets API, such as vmagent. Disabled by default for `vmselect`; `none` disables it |
| `--metadata.url` | `--vm.url` | URL serving `/api/v1/metadata` for the Thanos Metadata API. `none` disables it |

If vmagent scrapes instead of vmsingle, point `--targets.url` at vmagent (`http://vmagent:8429`).

## Network and TLS

| Flag | Default | Description |
|---|---|---|
| `--grpc.address` | `:10901` | StoreAPI, InfoAPI, Rules, Targets, Metadata, and gRPC health |
| `--grpc.tls-cert` | | Server certificate (PEM). Plaintext gRPC when empty. Reloaded when the file changes |
| `--grpc.tls-key` | | The certificate's private key (PEM) |
| `--grpc.tls-client-ca` | | CA for client certificates (PEM). Enables mutual TLS: clients without a valid certificate are rejected |
| `--grpc.tls-min-version` | `1.3` | Minimum TLS version: `1.0`, `1.1`, `1.2`, or `1.3` |
| `--http.address` | `:10902` | `/metrics`, `/-/healthy`, and `/-/ready` |
| `--http.enable-pprof` | `false` | Also serve `/debug/pprof` on the HTTP address |
| `--log.level` | `info` | `debug`, `info`, `warn`, or `error` |

The bridge has no authentication of its own, just like the Thanos sidecar:

- **gRPC.** Anyone who can reach the gRPC port can read all data the StoreAPI serves (see
  [Advertised time range](how-it-works.md#advertised-time-range); the full retention with
  `--store.window=0` or without object storage), and the Rules and Targets APIs expose your alerting
  rules and scrape targets. Keep the port on a trusted network,
  or enable TLS. With `--grpc.tls-client-ca`, only clients with a certificate signed by that CA can
  connect.
- **HTTP.** Metrics, health endpoints, and pprof are served without TLS or authentication. Keep the
  port internal, and only enable pprof while debugging.

The TLS flags correspond to the sidecar's `--grpc-server-tls-*` flags. The certificate files are read
again when they change, so rotated certificates (for example, from cert-manager) take effect without
a restart. Thanos Query connects with the same flags it uses for TLS-enabled sidecars:

```text
--grpc-client-tls-secure
--grpc-client-tls-ca=/certs/ca.crt
--grpc-client-tls-cert=/certs/tls.crt   # with mutual TLS
--grpc-client-tls-key=/certs/tls.key
```

## High availability

Run two or more VictoriaMetrics replicas, each with its own bridge. The replicas scrape the same
targets and have the same external labels, except for a unique `prometheus_replica`.

- **Thanos Query** deduplicates the replicas: `--query.replica-label=prometheus_replica`.
- **Compactor** deduplicates their blocks. Set both
  `--deduplication.replica-label=prometheus_replica` and `--deduplication.func=penalty`. The default
  merge interleaves samples from both replicas, which can make counters appear to go backwards and
  produce false spikes in `rate()`.
- **Stagger the builds** with `--shipper.stagger-per-ordinal=30m`, so the replicas don't export from
  VictoriaMetrics and upload at the same time.

## VictoriaMetrics cluster

Point `--vm.url` at `vmselect`, including the tenant, and get scrape targets from vmagent:

```sh
vm-thanos-bridge run \
  --vm.url=http://vmselect:8481/select/0/prometheus \
  --targets.url=http://vmagent:8429 \
  --rules.url=http://vmalert:8880 \
  --label=prometheus_replica=$(POD_NAME) \
  ...
```

- **Topology.** The bridges only read from `vmselect`; replication and deduplication of the data
  happen in the cluster. You can run two bridges with different replica labels, for example a
  StatefulSet of 2 with `--shipper.stagger-per-ordinal`. Both serve queries and ship the same blocks,
  which Compactor deduplicates. A single bridge works too: while it's down, Thanos Query only has the
  data that's already in the bucket, and the shipper catches up afterwards, within
  `--shipper.max-catch-up`.
- **Unavailable `vmstorage` nodes.** `vmselect` would answer with whatever the reachable nodes have.
  The bridge asks for `deny_partial_response=1` and treats partial responses as errors. Thanos Query
  then sees the bridge as unavailable instead of getting incomplete data, and block builds are retried
  instead of shipping incomplete blocks.
- **Health, targets, and metadata.** Readiness checks `vmselect`'s `/health`. `vmselect` has no
  targets API, so without `--targets.url` the Targets API is disabled. Metric metadata is read from
  `vmselect`; it's empty unless metadata reaches your cluster (`--metadata.url=none` disables the API).
- **Duplicate data from HA vmagents.** If two vmagents write the same series, configure
  `-dedup.minScrapeInterval` on `vmstorage` and `vmselect`, as VictoriaMetrics recommends. The exports
  the bridge uses return the samples as they're stored, without `vmselect`'s deduplication, so recent
  queries and blocks can have the samples of both vmagents until `vmstorage` deduplicates them in a
  background merge.
- **Tenants.** Run one bridge deployment per tenant (`/select/<accountID>/prometheus`), with the
  tenant as an external label, such as `--label=tenant=0`.

## Running on Kubernetes

The [Kubernetes example](../examples/kubernetes) is a complete starting point. The settings that
matter most:

- **Run the bridge in the same pod as VictoriaMetrics** and talk to it over `localhost`, as with a
  sidecar.
- **Expose the pod name** with the downward API (`POD_NAME` from `metadata.name`). It's used in
  `--label=prometheus_replica=$(POD_NAME)`, and its ordinal for `--shipper.stagger-per-ordinal`.
- **Use a persistent volume** for `--shipper.dir`.
- **Set `terminationGracePeriodSeconds`** above `--shipper.shutdown-upload-timeout`.
- **Set `GOMEMLIMIT`** well below the container's memory limit. It's a soft limit: near it, the Go
  garbage collector works harder instead of letting the heap grow into the container limit. The
  example uses `GOMEMLIMIT=400MiB`, a 256 MiB request, and a 1 GiB limit. See
  [Performance and sizing](performance.md).
- **Use `/-/ready` as the readiness probe.** It fails while VictoriaMetrics' `/health` does, so a
  headless Service drops the pod from Thanos Query's DNS discovery during VictoriaMetrics restarts.
- **Register the pods with Thanos Query** through a headless Service, for example
  `--endpoint=dnssrv+_grpc._tcp.vm.monitoring.svc.cluster.local`.
