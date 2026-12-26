# Compatibility and limitations

## Tested versions

| Component | Versions |
|---|---|
| VictoriaMetrics single-node, vmalert, vmagent | v1.158.0 |
| VictoriaMetrics cluster (vmselect, vminsert, two vmstorage nodes) | v1.158.0-cluster |
| VictoriaMetrics' native export format, decoded samples bit-identical to the JSON export | v1.87.0, v1.102.0, v1.122.0, v1.158.0 (the last single-node and cluster) |
| Thanos Query, Query Frontend, Store Gateway, Compactor | v0.42.5 |
| Prometheus Operator configuration (`promconfig-sync`) | The `prometheus.yaml.gz` Secret format of current releases |

CI runs the smoke test against VictoriaMetrics v1.158.0 (single-node and cluster) and checks the
native format against the older releases listed above.

## What the bridge relies on

The bridge depends on documented interfaces, with one exception. It doesn't import Thanos' or
VictoriaMetrics' Go packages.

- **VictoriaMetrics:**
  - `/api/v1/export` (JSON lines, `null` for staleness markers, `reduce_mem_usage`)
  - `/api/v1/export/native`, the exception: VictoriaMetrics' storage block format, which it doesn't
    document and may change between releases. The decoder is ported from VictoriaMetrics and checked
    in CI against several releases, and the bridge falls back to the JSON export if decoding fails.
  - `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/<name>/values`,
    `/api/v1/targets`, `/api/v1/metadata`, and `/health`
  - for a cluster, the same paths below `/select/<tenant>/prometheus`, plus `deny_partial_response`
    and `isPartial`. `/health` is at vmselect's root, and targets come from vmagent
    (`--targets.url`), because vmselect has no targets API
  - vmalert's `/api/v1/rules`
- **Thanos:**
  - the StoreAPI, InfoAPI, Rules, Targets, and Metadata protobuf definitions. The Go code is
    generated from Thanos v0.42.5's `.proto` files with protobuf-go (`make proto`)
  - the Prometheus TSDB block format with Thanos' `meta.json`
  - the object storage layout that Store Gateway and Compactor read
- **Go libraries:** besides gRPC and protobuf, mainly `prometheus/prometheus` (the TSDB index and
  chunk writers, and labels), `thanos-io/objstore`, and `klauspost/compress` (zstd, for native
  exports).

Blocks are standard Thanos blocks: once uploaded, they stay readable whatever happens to the bridge.
Blocks built by the bridge pass `thanos tools bucket verify`, and go through compaction and
downsampling with a compactor that halts on any error (`make e2e` with `DAYS=4`).

Newer Thanos and VictoriaMetrics releases usually keep these interfaces; Thanos' protobuf changes are
additive. If one does change, the bridge needs an update.

## Versioning

Versions follow [Semantic Versioning](https://semver.org/). Before 1.0, any release may change
flags, metrics, and the shipper's state format. The [changelog](../CHANGELOG.md) lists such changes.

## Limitations

The bridge replaces the Thanos sidecar. It doesn't make VictoriaMetrics behave exactly like
Prometheus.

### Rule evaluation

vmalert evaluates rules against VictoriaMetrics with MetricsQL, which computes `rate()` and
`increase()` differently from PromQL:

- there's no extrapolation to the edges of the window,
- the last sample before the window is included, and
- the first sample of a new series counts as an increase.

Results for busy counters are close. Sparse counters and short windows can differ noticeably, which
matters for alert thresholds. If your rules need PromQL semantics, evaluate them through Thanos Query:
use Thanos Ruler, or point vmalert's datasource at Thanos Query.

Queries through Thanos Query, such as Grafana dashboards, always use PromQL: Thanos Query evaluates
them and only gets raw samples from the bridge.

### Native histograms

VictoriaMetrics doesn't store Prometheus native histograms
([VictoriaMetrics#3733](https://github.com/VictoriaMetrics/VictoriaMetrics/issues/3733)). When it
scrapes, it stores the classic `_bucket` series. Native histograms received via remote write are
converted to VictoriaMetrics' `vmrange` buckets, which PromQL can't use. Only classic histograms are
supported: dashboards and rules written for native histograms need the classic form.

### Exemplars

VictoriaMetrics doesn't store exemplars, and the bridge doesn't implement the Exemplars API.

### Connection resets inside a VictoriaMetrics cluster

`vmselect` ends an export as if it were complete when its connection to `vmstorage` is reset and the
retry is reset too (as of v1.158.0). Exports have no end marker, so the bridge can't notice, and the
block misses data. In tests, stopping, killing, and restarting `vmstorage` was always detected.
Single-node VictoriaMetrics isn't affected.

### Invalid UTF-8

VictoriaMetrics accepts label values that aren't valid UTF-8, but Thanos' APIs don't. The bridge
replaces each invalid byte with the replacement character U+FFFD, in queries and in blocks. Series that
only differ in invalid bytes become one series, and a matcher for the replaced value finds nothing in
recent data, because VictoriaMetrics still has the original.

### Value precision

VictoriaMetrics stores values as a decimal mantissa of about 12 to 15 significant digits, with an
exponent shared per storage block, so values can differ from the scraped ones by a relative error of
up to about 1e-12. Values also aren't bit-stable over time: a background merge in VictoriaMetrics can
change a value by an ULP, and values much smaller than others in their storage block can lose digits.
A shipped block keeps the values as they were exported when it was built.

### Duplicate timestamps

VictoriaMetrics can keep several samples with the same timestamp, for example a staleness marker for
a series with explicit timestamps. The bridge keeps one, independent of their order: a value beats a
staleness marker, and the larger value wins between two values.

### Late samples

Samples that arrive after their window has been shipped stay in VictoriaMetrics only, until its
retention removes them. Increase `--shipper.upload-delay` if this happens regularly.

### Label and series lookups

VictoriaMetrics indexes series by day. `SkipChunks` series lookups, label names, and label values can
therefore include series that only have samples earlier the same day. This affects Thanos Query's
`/api/v1/series`, `/api/v1/labels`, and `/api/v1/label/<name>/values`, and Grafana's label
suggestions. Queries for samples aren't affected.

### Targets

With `-promscrape.dropOriginalLabels`, which saves memory when many targets are dropped,
VictoriaMetrics reports neither discovered labels nor dropped targets. Thanos Query's target
deduplication orders targets by their discovered labels, so targets that share a scrape URL, such as
a kubelet selected by several Services, may then be listed once per replica.
