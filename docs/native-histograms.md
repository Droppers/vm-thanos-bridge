# Native histograms

VictoriaMetrics doesn't store Prometheus native histograms. It stores every histogram as separate
series: `<name>_bucket{vmrange="<lower>...<upper>"}` with the count of each bucket, plus
`<name>_count` and `<name>_sum`. PromQL can't use `vmrange` buckets, so in Thanos those histograms
have no quantiles.

With `--native-histograms`, the bridge rebuilds them as native histograms. It serves them through
the StoreAPI and writes them to the blocks it ships, next to the `vmrange` series, which stay as
they are. A histogram named `<name>` can then be queried like one that Prometheus scraped:

```promql
histogram_quantile(0.95, sum(rate(http_request_duration_seconds[5m])))
```

## Which histograms

Two kinds of histograms end up as `vmrange` buckets in VictoriaMetrics, and each becomes its own
kind of native histogram:

| `--native-histograms` | Source | Becomes |
|---|---|---|
| `exponential` | Prometheus native histograms received via remote write (from Prometheus, Grafana Alloy, or the OpenTelemetry Collector), and OpenTelemetry exponential histograms | A native histogram with its original schema, buckets, and zero bucket |
| `victoriametrics` | Histograms of the [VictoriaMetrics/metrics](https://github.com/VictoriaMetrics/metrics) library: VictoriaMetrics' own `vm_*` metrics, vmagent, vmalert, and applications using the library, and `histogram_over_time` or stream aggregation results | A native histogram with custom buckets: the library's fixed bucket bounds |
| `all` | Both | |
| `none` (default) | Nothing is converted | |

Classic histograms (`le` buckets) need no conversion and are served as they are.

Set the same value on every bridge of a replica group and on `build-block`. A setting change applies
to blocks built afterwards; existing blocks don't change.

## How it works

The bridge finds the histograms through VictoriaMetrics' index: the names of series with a
`vmrange` label. The StoreAPI caches that list for a minute, so a new histogram can take a minute to
appear. A query that selects a histogram by name, such as `http_request_duration_seconds{job="api"}`,
also exports its `_bucket`, `_count`, and `_sum` series. The bridge then groups them per histogram and
rebuilds one native histogram sample per timestamp. It does this with the same spillable sort as
regular queries, so memory stays bounded. Label APIs also list the histograms.

- **Exponential buckets.** VictoriaMetrics writes the bounds of bucket `i` as `base^(i-1)...base^i`,
  with `base = 2^(2^-schema)`, rounded to four significant digits. The bridge finds the one schema
  (−4 to 8) and index that round to both bounds, and rejects a bucket that matches none or several.
  The zero bucket is written as `-threshold...threshold`. Prometheus' default threshold, 2^-128, is
  restored exactly from its rounded form.
- **VictoriaMetrics buckets.** The library's 18 buckets per power of ten aren't powers of two, so they
  become native histograms with custom buckets. All of them use the library's complete list of 487
  bounds, so histograms of different instances aggregate without reconciling bucket layouts.
- **Windows.** Every decision depends only on the samples of one block window: the layout, integer or
  float encoding, and inferred zero thresholds. A block and a live answer for the same window
  therefore have identical chunks, and Thanos drops the duplicate during the hand-off.
- **Samples.** A sample needs a `_count` at its timestamp. The buckets must add up to the count, or to
  less if the sum is NaN. `_sum` is used if the window has one (see [Limitations](#limitations)).
  Staleness markers stay staleness markers. Windows with whole counts get integer histogram chunks,
  others float histogram chunks.

## Verification

`test/e2e-native-histograms.sh` runs real VictoriaMetrics, Prometheus, and Thanos binaries:

1. Four days of Prometheus native histograms are remote-written to VictoriaMetrics and to a reference
   Prometheus. They include several schemas, a schema reduction, negative values, zero buckets, and
   counter resets. A histogram in VictoriaMetrics' layout is imported too.
2. Blocks are built, then compacted and downsampled by Thanos Compactor (strict mode).
3. Thanos Query results are compared with the reference Prometheus through Store Gateway, the bridge,
   and both together:
   - raw histogram samples must be identical;
   - `histogram_quantile`, `histogram_count`, `histogram_sum`, and `histogram_fraction` over `rate()`
     must be identical to within a relative 1e-9;
   - VictoriaMetrics-layout histograms must have exactly VictoriaMetrics' bucket counts.

```sh
make build
go build -o bin/histgen ./hack/histgen
VM_BIN=victoria-metrics-prod THANOS_BIN=thanos PROMETHEUS_BIN=prometheus bash test/e2e-native-histograms.sh
```

## Cost

The original `vmrange` series stay, so the native histograms are extra data, only for histograms.
Per 2h window:

| Histogram | `vmrange` series | Native histogram |
|---|---|---|
| Exponential, schema 3, about 40 buckets, every 15s | 26 KB | 16 KB (+60%) |
| VictoriaMetrics layout, 20 buckets, every 30s | 4.7 KB | 6.4 KB (+134%) |
| VictoriaMetrics layout, 20 buckets, every 15s | 9.4 KB | 9.2 KB (+98%) |

Every chunk with custom buckets repeats the 487 bounds (about 3.5 KB), so these chunks hold up to
480 samples, a whole 2h window at 15s. Rebuilding takes about 70 ns per component sample, mostly
Prometheus' chunk encoding. When the feature is off, nothing changes.

## Limitations

- **Zero thresholds aren't always known.** VictoriaMetrics doesn't store an empty zero bucket, and
  so doesn't store its threshold. The bridge takes the threshold from the nearest zero bucket in
  the same counter reset segment, and otherwise uses 2^-128. That only matters for a histogram that
  has never had a value in its zero bucket.
- **Some information is lost.** VictoriaMetrics doesn't keep counter reset hints, whether a histogram
  is a gauge histogram, or empty buckets. Sums keep VictoriaMetrics' precision of about 13
  significant digits.
- **OpenTelemetry scales above 8** have no Prometheus schema and aren't converted. VictoriaMetrics'
  rounded bounds can't tell them apart from neighboring buckets anyway.
- **Histograms without a sum.** OpenTelemetry leaves out the sum when negative values were recorded.
  The bridge then uses NaN. Thanos' downsampling skips samples with a NaN sum, so such histograms
  are missing from downsampled data.
- **One layout per series.** A window where one histogram has buckets of both layouts, or of another
  layout, isn't converted. If a series changes layout between windows, it does so with both layouts
  enabled. For example, an application moves from the VictoriaMetrics library to Prometheus native
  histograms and keeps the metric name and labels. Thanos Compactor (up to at least v0.42.5) then
  panics when downsampling it
  ([thanos#8698](https://github.com/thanos-io/thanos/issues/8698)).
- **Thanos downsampling.** In Thanos v0.42.5, rates from downsampled data can be several times too
  high for native histograms whose resolution was reduced, and around some counter resets. This also
  happens with blocks written by Prometheus itself, so it isn't caused by the conversion. Raw data is
  correct.
- **Matchers on `vmrange`** never select the native histogram, which has no `vmrange` label.
