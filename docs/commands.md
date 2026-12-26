# Commands

```text
vm-thanos-bridge <run|promconfig-sync|build-block|verify|version> [flags]
```

- [`run`](#run): serve queries and ship blocks
- [`promconfig-sync`](#promconfig-sync): generate a scrape config from the Prometheus Operator's
- [`build-block`](#build-block): build or upload the block of one window
- [`verify`](#verify): check the bridge's answers against shipped blocks and a reference stack
- [`version`](#version)

## run

The main command. See [Configuration](configuration.md) for all its flags.

## promconfig-sync

Keeps a VictoriaMetrics scrape configuration in sync with the configuration the Prometheus Operator
generates for a `Prometheus` resource. VictoriaMetrics then scrapes the same targets, with the same
relabeling, as that Prometheus would, and your `ServiceMonitor`, `PodMonitor`, `Probe`, and
`ScrapeConfig` resources keep working.

| Flag | Default | Description |
|---|---|---|
| `--in` | `/etc/prometheus/config/prometheus.yaml.gz` | The operator-generated Prometheus configuration, gzipped or plain |
| `--out` | `/etc/vmagent/config_out/scrape.yaml` | Where to write the scrape configuration |
| `--env` | | `NAME=VALUE` substituted for `$(NAME)` in the input. Repeatable. `$(SHARD)` defaults to `0`; other placeholders without a value are left as they are |
| `--interval` | `30s` | How often to check the input for changes |
| `--once` | `false` | Write the configuration once and exit, for an init container |
| `--log.level` | `info` | `debug`, `info`, `warn`, or `error` |

The operator stores the configuration in the Secret `prometheus-<name>` (key `prometheus.yaml.gz`),
in the namespace of the `Prometheus` resource. Mount it into the pod, and run `promconfig-sync` twice:

- **as an init container** with `--once`, so the configuration exists before VictoriaMetrics starts,
- **as a sidecar** without `--once`, so changes to your monitors are picked up.

Write to a volume shared with VictoriaMetrics, such as an `emptyDir`. Point vmsingle's
`-promscrape.config` (or vmagent's) at the output, and set `-promscrape.configCheckInterval` so
VictoriaMetrics reloads it when it changes. The output is replaced atomically, and only when it
changes.

What it changes:

- **Sections VictoriaMetrics doesn't use are removed:** `rule_files`, `alerting`, `remote_write`,
  `remote_read`, `storage`, `tracing`, `otlp`, and `runtime`.
- **External labels are removed.** VictoriaMetrics would attach them to every series it stores; with
  the bridge, they're added by the bridge, like the Thanos sidecar does. `evaluation_interval`,
  `rule_query_offset`, and `query_log_file` are removed too. Only `scrape_interval` and
  `scrape_timeout` stay global; other global settings are removed and logged as warnings.
- **Global scrape limits are copied into each job,** because VictoriaMetrics only supports them per
  job: `sample_limit`, `label_limit`, and `body_size_limit` (as `max_scrape_size`).
- **Per-job settings VictoriaMetrics doesn't support are removed and logged as warnings,** for
  example `target_limit`, `keep_dropped_targets`, scrape protocol settings, and native histogram
  settings. Check the log after the first run: each warning describes where scraping will differ
  from Prometheus.

Use the same replica label as the operator (`prometheus_replica`) so that Thanos deduplication and
existing dashboards keep working.

## build-block

Builds the block of one window from VictoriaMetrics, optionally uploads it, and prints its
statistics as JSON. Use it for one-off backfills beyond `--shipper.max-catch-up`, for capacity tests
before enabling shipping, and to profile builds.

| Flag | Default | Description |
|---|---|---|
| `--vm.url` | `http://localhost:8428` | VictoriaMetrics URL |
| `--mint` | | Window start, as Unix milliseconds or RFC 3339 |
| `--maxt` | | Window end, exclusive |
| `--label` | | External label `name=value`. Repeatable. Use the same labels as the replica's bridge |
| `--dir` | `./blocks` | Output directory |
| `--objstore.config-file` | | If set, upload the block |
| `--keep` | `true` | Keep the local block after uploading it |
| `--format` | `native` | Export format: `native` or `json` |
| `--coalesce-samples` | `0` | Sample budget for joining a series' fragments (`0` = default; negative = off) |
| `--run-buffer-mb` | `64` | Build memory, in MiB, before a sorted run is spilled |
| `--cpu-profile` | | Write a CPU profile of the build to this file |
| `--heap-profile` | | Write a heap profile at peak heap usage to this file |

For example, to build and upload the 08:00–10:00 UTC window of replica `vm-0`:

```sh
vm-thanos-bridge build-block \
  --vm.url=http://localhost:8428 \
  --mint=2026-01-15T08:00:00Z --maxt=2026-01-15T10:00:00Z \
  --label=prometheus_replica=vm-0 \
  --objstore.config-file=/etc/thanos/bucket.yaml
```

The output includes the block's ULID and directory, its series, chunks, and samples, the time spent
exporting and writing, and the peak heap and RSS of the build.

`build-block` doesn't check the bucket for existing blocks. Only use it for windows the bridge doesn't
ship itself, and check with `thanos tools bucket inspect` that no block of the same replica overlaps
the window, including blocks Compactor merged across it. Compactor halts on overlapping blocks unless
vertical compaction is on. It ignores new blocks for 30 minutes (`--consistency-delay`), so stop it
while you add a window between blocks it hasn't merged yet, and start it again after that time. Like the shipper, `build-block` streams a whole window in one export
request.

## verify

Runs continuous correctness checks and exposes the results as metrics (`vmverify_*`) and as JSON on
`/mismatches` and `/queries`. It has two independent parts, the differential fuzzer and the query
checks. Run it for a while before you rely on the bridge, and after upgrades.

### Differential fuzzer

The fuzzer sends random StoreAPI requests to two sides and compares the answers:

- **Thanos Store Gateway** (`--store.address`), answering from the blocks one replica uploaded, and
- **the bridge's code, running inside `verify`**, answering from that replica's VictoriaMetrics
  (`--vm.url`).

Requests cover `Series`, `LabelNames`, and `LabelValues`, with random matchers, odd time ranges,
sharding, limits, `WithoutReplicaLabels`, and `SkipChunks`. Time ranges are drawn from the windows
Store Gateway has for the replica (`--label`), within `--fuzz.max-age`. The answers must match
sample for sample, and chunks byte for byte.

| Flag | Default | Description |
|---|---|---|
| `--vm.url` | | VictoriaMetrics of the replica under test. Empty disables the fuzzer |
| `--store.address` | | Store Gateway's gRPC address |
| `--label` | | External labels of the replica under test. Repeatable |
| `--store.retention` | `48h` | VictoriaMetrics' retention, as for `run` |
| `--store.export-format` | `native` | Export used by the embedded bridge |
| `--tmp-dir` | system temp dir + `/vmverify` | Spill directory of the embedded bridge |
| `--fuzz.interval` | `5s` | Pause between cases |
| `--fuzz.max-age` | `40h` | Never request older data. Keep it inside VictoriaMetrics' retention |
| `--fuzz.chunk-window` | `2h` | The shipper's block duration |
| `--fuzz.max-series` | `5000` | Draw a new request if one selects more series |
| `--fuzz.max-samples` | `2000000` | Shrink the time range above this sample estimate |
| `--fuzz.timeout` | `2m` | Timeout per request |
| `--fuzz.recheck-delay` | `30s` | Run cases with differences again after this delay. Negative disables rechecks |
| `--fuzz.seed` | `0` | Random seed (`0` = time based) |
| `--replay` | | Run the cases in this file (JSON from `/mismatches`) once, print the results, and exit |

A case with differences runs again after `--fuzz.recheck-delay`. If the recheck is clean, the
difference is counted as transient (`vmverify_fuzz_transient_mismatches_total`), for example data
that changed while the case ran. Differences that persist are counted in
`vmverify_fuzz_mismatches_total` by kind, and logged.

Some differences are expected and counted separately, in
`vmverify_fuzz_expected_differences_total`:

| Kind | Meaning |
|---|---|
| `skipchunks_extra_series`, `labels_extra` | VictoriaMetrics' index has day granularity, so series lookups and label names and values can include series from earlier the same day |
| `series_without_samples` | A series' chunks overlap the range, but none of its samples fall inside it |
| `value_ulp`, `chunks_ulp` | Values a few ULP apart. VictoriaMetrics stores values as a decimal mantissa with an exponent shared per storage block, and background merges can change the exponent |
| `value_precision` | Values much smaller than others in their storage block lose digits when a merge changes the block |
| `limit_other_series` | A request with a limit returned a different, equally valid subset of series. Limited requests are compared with Store Gateway's complete answer, because Store Gateway applies limits per block |
| `store_unsorted`, `store_duplicate_series` | Store Gateway's own ordering after adding external labels. Thanos Query re-sorts and merges these |

### Query checks

The query checks run PromQL range queries from `--query.file` every `--query.interval` and compare:

- **Thanos Query with Query Frontend** (`frontend` check). Both must return exactly the same result.
  Query is split at the frontend's interval (`--query.frontend-split-interval`), and both run with
  `dedup=false`, because the first range of a split query and penalty deduplication both depend on
  where the query starts.
- **Thanos Query with a reference stack** (`reference` check), such as Prometheus with the Thanos
  sidecar, within a per-query tolerance.
- **The reference's own replicas with each other** (`baseline` check), with the same tolerance. Scrape
  timing makes some data, such as a load-balanced API server, differ between Prometheus replicas as
  much as between Prometheus and VictoriaMetrics. The baseline shows how much difference to expect.

| Flag | Default | Description |
|---|---|---|
| `--query.url` | | Thanos Query of the stack under test. Empty disables the query checks |
| `--query.frontend-url` | | Its Query Frontend |
| `--query.frontend-split-interval` | `4h` | The frontend's `--query-range.split-interval` |
| `--query.reference-url` | | Thanos Query of the reference stack |
| `--query.file` | | Queries, one per line. A comment line `# tol=x` sets the tolerance of the next query |
| `--query.default-tolerance` | `0.02` | Relative tolerance for queries without `# tol=` |
| `--query.drop-label` | `prometheus_replica`, `prometheus` | Labels ignored when matching series with the reference. Repeatable |
| `--query.interval` | `10m` | Time between rounds |
| `--query.range` | `6h` | Range of each query |
| `--query.step` | `1m` | Step of each query |
| `--query.offset` | `2m` | Queries end this long before now |

Avoid queries that select every series: without caching and split by shard, they're expensive for
Store Gateway.

### Other flags

| Flag | Default | Description |
|---|---|---|
| `--http.address` | `:10902` | Metrics, `/mismatches`, `/queries`, and `/-/healthy` |
| `--log.level` | `info` | `debug`, `info`, `warn`, or `error` |

## version

Prints the version, the Git revision, and the Go version. The `vmbridge_build_info` metric exposes
the same information.
