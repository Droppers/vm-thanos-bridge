<p align="center">
  <img src="docs/assets/vm-thanos.svg" alt="VictoriaMetrics → vm-thanos-bridge → Thanos" width="420">
</p>

<p align="center">
  <a href="https://github.com/Droppers/vm-thanos-bridge/actions/workflows/ci.yml"><img src="https://github.com/Droppers/vm-thanos-bridge/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Droppers/vm-thanos-bridge/releases/latest"><img src="https://img.shields.io/github/v/release/Droppers/vm-thanos-bridge" alt="Latest release"></a>
  <a href="go.mod"><img src="https://img.shields.io/github/go-mod/go-version/Droppers/vm-thanos-bridge" alt="Go version"></a>
  <a href="https://github.com/Droppers/vm-thanos-bridge/pkgs/container/vm-thanos-bridge"><img src="https://img.shields.io/badge/image-ghcr.io-2496ED?logo=docker&amp;logoColor=white" alt="Container image on ghcr.io"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/Droppers/vm-thanos-bridge" alt="License"></a>
</p>

# vm-thanos-bridge

A Thanos sidecar for VictoriaMetrics. Replace Prometheus with VictoriaMetrics
and keep Thanos Query, Store Gateway, Compactor, and your object storage.
You don’t need Thanos Receive.

> [!WARNING]  
> This is mostly an experiment to see if Victoria Metrics can be used as a
> drop-in replacement for Prometheus. The short answer is, yes. This project
> is quite optimised, and feature-complete.
>
> The reality is that there are some [limitations](#limitations), and it has only
> been verified with real metrics in a 2 node vmsingle setup, with 1.5m timeseries,
> and 65k samples/s.
>
> While Vitoria Metrics will support object storage natively in the future,
> it will never be a drop-in replacement for Thanos.

## How it fits together

```text
 targets ◄── scrape ── vmsingle ◄──────────── vmalert
                          ▲                     ▲
             raw samples, │                     │ rules and alerts
        labels, metadata, │                     │
                  targets │                     │
                    ┌─────┴─────────────────────┴─────┐
                    │ vm-thanos-bridge                │
                    └─────┬─────────────────────┬─────┘
                          ▲                     │ 2h blocks
           Thanos APIs    │                     ▼
               (gRPC)     │               object storage ◄── Compactor
                          │                     ▲
  Grafana ──► Thanos Query ────────────► Store Gateway
```

Arrows point from the component making a request or writing data to the
component it talks to. This shows a single-node setup. With a
VictoriaMetrics cluster, the bridge reads from `vmselect` and gets scrape
targets from `vmagent` if configured.

Thanos Query reads recent samples from the bridge and older samples from
Store Gateway. Thanos Query still evaluates PromQL; the bridge supplies
raw samples. If Grafana already queries Thanos, its datasource URL stays
the same.

By default, the bridge waits 30 minutes after each two-hour window closes
before building and uploading a block. The blocks use the standard Thanos
format, so Store Gateway and Compactor can still use them if you stop
running the bridge.

## Limitations

The bridge replaces the Thanos sidecar. It doesn’t make VictoriaMetrics
behave exactly like Prometheus.

- **Native histograms are rebuilt, not stored.** VictoriaMetrics stores them
  as `vmrange` buckets. With `--native-histograms`, the bridge serves and
  ships them as native histograms again, with a few
  [limitations](docs/native-histograms.md#limitations). Exemplars aren’t
  supported.
- **Rules can give different results.** When `vmalert` queries
  VictoriaMetrics, it uses MetricsQL. `rate()` and `increase()` can differ
  from PromQL, especially for sparse counters or short windows. If your
  rules need PromQL, use Thanos Ruler or point `vmalert` at Thanos Query.
- **Late samples don’t update shipped blocks.** A sample that arrives after
  its window ships stays in VictoriaMetrics until local retention removes
  it. If this happens regularly, increase `--shipper.upload-delay`.
- **Label and series lookups can include matches outside the requested time range.**
  VictoriaMetrics indexes series by day, so `/labels` and `/series` can
  return labels or series from earlier the same day. Sample queries aren’t
  affected by this indexing behavior.
- **Sample values can differ.** VictoriaMetrics rounds floating-point
  values. If an export includes multiple samples for the same series and
  timestamp, the bridge keeps one: a value beats a staleness marker, and
  the larger value wins when both are values.
- **Dropped targets may be missing.** With `-promscrape.dropOriginalLabels`
  enabled, VictoriaMetrics omits dropped targets and discovered labels.
  Thanos may then list targets that share a scrape URL once per replica.

Use `vm-thanos-bridge verify` to compare live samples with shipped blocks
or check queries against your existing Prometheus and Thanos setup.

## Try it locally

With Docker Compose installed:

```sh
git clone https://github.com/Droppers/vm-thanos-bridge.git
cd vm-thanos-bridge/examples/docker-compose
docker compose up -d
```

Open [Thanos Query](http://localhost:10902) and run
`rate(vm_rows_inserted_total[5m])`. On the **Stores** page, the bridge shows
up as a sidecar with `prometheus_replica="vm-0"`. After about 15 minutes,
Store Gateway should have its first block.

The [Compose example](examples/docker-compose) scrapes its own services
and writes 10-minute blocks to a local volume. It doesn’t need a cloud
account. To stop it and delete the demo data, run `docker compose down -v`.

## Connect it to an existing Thanos setup

Use the [Kubernetes example](examples/kubernetes) if you already run Thanos
on Kubernetes. It deploys two single-node VictoriaMetrics replicas, each
with a bridge and its own persistent volume. The [Helm examples](examples/helm)
cover the upstream `victoria-metrics-single` chart and existing `VMSingle`
or `VMCluster` installations, including `victoria-metrics-k8s-stack`.

For a single-node setup, a bridge running alongside VictoriaMetrics and
`vmalert` can start with:

```sh
vm-thanos-bridge run \
  --vm.url=http://localhost:8428 \
  --rules.url=http://localhost:8880 \
  --label=prometheus_replica=vm-0 \
  --objstore.config-file=/etc/thanos/bucket.yaml \
  --shipper.dir=/data/vmbridge \
  --store.retention=48h
```

Use the same bucket as Store Gateway and Compactor. Register the bridge’s
gRPC address (port `10901` by default) with Thanos Query as you would a
sidecar. Omit `--rules.url` if you don’t run `vmalert`. If `vmagent` does
the scraping, point `--targets.url` at it.

- **Keep `--shipper.dir` on persistent storage.** The bridge keeps its state
  and unfinished uploads there so it can resume after a restart.
- **Keep enough data in VictoriaMetrics to catch up.** Set `-retentionPeriod`
  longer than `--store.retention`. The catch-up period (`--shipper.max-catch-up`),
  block duration, and upload delay (including any replica stagger) must add
  up to less than `--store.retention`. The Kubernetes example keeps three
  days in VictoriaMetrics and sets the bridge’s retention to 48 hours.
- **Leave time for shutdown.** Set `terminationGracePeriodSeconds` above
  `--shipper.shutdown-upload-timeout` (five minutes by default) so an
  upload in progress has time to finish.
- **Backfill is opt-in.** Set `--shipper.initial-backfill` if you want to ship
  data already in VictoriaMetrics on the bridge’s first start.

### High availability

Have the single-node replicas scrape the same targets. Give them the same
external labels except for `prometheus_replica`, which must be unique per
replica.

Add `--query.replica-label=prometheus_replica` to Thanos Query. On Thanos
Compactor, set both:

```text
--deduplication.replica-label=prometheus_replica
--deduplication.func=penalty
```

Use `penalty`: the default compactor merge interleaves samples from both
replicas, which can make counters appear to go backwards and produce
false spikes in `rate()`.

### VictoriaMetrics cluster

Point `--vm.url` at `vmselect` and include the tenant in the URL, for
example `http://vmselect:8481/select/0/prometheus`. Run a separate bridge
deployment per tenant and include the tenant as an external label,
such as `--label=tenant=0`. Point `--targets.url` at `vmagent` if you want
Thanos to show scrape targets.

The bridge rejects partial responses from `vmselect` rather than shipping
incomplete data when a `vmstorage` node is unavailable. If two `vmagent`
replicas send the same series, configure deduplication in VictoriaMetrics;
the bridge exports what `vmselect` returns.

### Prometheus Operator

If you want to keep your `ServiceMonitor`, `PodMonitor`, `Probe`, and
`ScrapeConfig` resources, use `vm-thanos-bridge promconfig-sync`. It reads
the Prometheus Operator’s `prometheus.yaml.gz` Secret and writes a scrape
config for `vmsingle` or `vmagent`. Use `--once` in an init container, or
leave it running to pick up changes.

## Check that it’s working

Look for the bridge on Thanos Query’s **Stores** page. Then check the
bridge’s `/-/ready` and `/metrics` endpoints on port `10902`.

For shipping, start with two metrics:

- `vmbridge_shipper_oldest_unshipped_window_age_seconds`: how long it’s
  been since the oldest unshipped window closed. Alert before it reaches
  your catch-up limit.
- `vmbridge_shipper_windows_total{result="abandoned"}`: alert on any
  increase. These windows fell outside the catch-up period and won’t be
  shipped automatically.

## Network access

Keep both bridge ports on a trusted network. gRPC is unauthenticated by
default; set `--grpc.tls-cert`, `--grpc.tls-key`, and `--grpc.tls-client-ca`
to require client certificates. The HTTP metrics and health endpoints do
not provide TLS or authentication.

## Install and configure

- **Container:** `ghcr.io/droppers/vm-thanos-bridge:<version>` for Linux
  `amd64` and `arm64`. The demo uses `latest`; pin a version for deployments.
- **Binary:** [GitHub Releases](https://github.com/Droppers/vm-thanos-bridge/releases)
  has Linux and macOS binaries and checksums.
- **Source:** run `make build` from the repository root with the Go version
  in [`go.mod`](go.mod).

[Configuration](docs/configuration.md) describes every flag, or run
`vm-thanos-bridge run --help`. The other subcommands have their own help:
`promconfig-sync`, `build-block` (build or upload a block for one time
window), and `verify`. See [Commands](docs/commands.md).

Tested with VictoriaMetrics `v1.157.0` and `v1.158.0` (single-node and
cluster) and Thanos `v0.42.4` and `v0.42.5`. The bridge uses
VictoriaMetrics’ native export by default and falls back to JSON if it
can’t decode it. Check the [changelog](CHANGELOG.md) before upgrading:
flags, metrics, and shipper state may change before 1.0.

## Documentation

The [docs](docs) go into more depth:

- [How it works](docs/how-it-works.md): serving queries, building and shipping
  blocks, and what the shipper guarantees
- [Configuration](docs/configuration.md): every flag, retention and timing,
  high availability, VictoriaMetrics cluster, TLS, and Kubernetes
- [Commands](docs/commands.md): `promconfig-sync`, `build-block`, and `verify`
- [Monitoring](docs/monitoring.md): metrics, alerts, and troubleshooting
- [Performance and sizing](docs/performance.md): measurements and tuning
- [Compatibility and limitations](docs/compatibility.md)
- [Development](docs/development.md)

## Development

See [Development](docs/development.md) for all tests and the release process.

- `make test` runs the Go tests.
- `make smoke` checks live queries and shipped blocks. Use
  `VM_MODE=cluster make smoke` to test against `vmselect`.
- `make e2e` ships synthetic data and checks that Thanos can compact,
  downsample, and verify the resulting blocks.

## License

[Apache License 2.0](LICENSE). See also [NOTICE](NOTICE).

This project is not affiliated with Thanos, Prometheus, or VictoriaMetrics.
