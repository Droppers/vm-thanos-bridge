# Monitoring

## Endpoints

The bridge serves these on `--http.address` (`:10902` by default):

| Path | Description |
|---|---|
| `/metrics` | Prometheus metrics |
| `/-/healthy` | Always `OK` while the process runs. Use it as the liveness probe |
| `/-/ready` | `OK` when VictoriaMetrics' `/health` answers within 3 seconds. Use it as the readiness probe |
| `/debug/pprof/` | Go profiling, only with `--http.enable-pprof` |

The gRPC port also serves the standard gRPC health service.

## Metrics

Besides the metrics below, the bridge exposes the standard Go and process metrics.

### Shipping

| Metric | Type | Description |
|---|---|---|
| `vmbridge_shipper_oldest_unshipped_window_age_seconds` | gauge | Time since the end of the oldest closed window whose data isn't in the bucket (`0` = none). Normally below the upload delay plus build time |
| `vmbridge_shipper_pending_windows` | gauge | Closed windows past the upload delay that aren't shipped yet |
| `vmbridge_shipper_windows_total{result}` | counter | Windows by outcome, see below |
| `vmbridge_shipper_last_success_timestamp_seconds` | gauge | Time of the last successful upload |
| `vmbridge_shipper_last_uploaded_window_end_timestamp_seconds` | gauge | End of the most recently uploaded window |
| `vmbridge_shipper_storeapi_window_start_timestamp_seconds` | gauge | Start of the oldest window the StoreAPI still serves because it isn't reliably queryable from the bucket yet |
| `vmbridge_shipper_phase_duration_seconds{phase}` | histogram | Duration of the `ingest` (export and encode), `write`, and `upload` phases of a block |
| `vmbridge_shipper_last_block_series`, `vmbridge_shipper_last_block_samples` | gauge | Size of the last uploaded block |
| `vmbridge_shipper_upload_resumed_bytes_total` | counter | Bytes not uploaded again because an interrupted earlier attempt of the same block had stored them |
| `vmbridge_shipper_native_export_fallbacks_total` | counter | Windows built again with the JSON export because the native export couldn't be decoded |

The `result` label of `vmbridge_shipper_windows_total`:

| Result | Meaning |
|---|---|
| `uploaded` | A block was built and uploaded |
| `empty` | The window had no data, so there was nothing to upload |
| `covered` | Blocks in the bucket already covered the window, for example blocks uploaded before a state reset, or Compactor output |
| `recovered` | An upload whose outcome was unknown (after a restart or an object storage error) turned out to be complete |
| `failed` | Building or uploading failed. The window is retried with backoff |
| `abandoned` | The window fell behind `--shipper.max-catch-up` and won't be shipped automatically |

### Queries

| Metric | Type | Description |
|---|---|---|
| `vmbridge_store_requests_total{method,result}` | counter | StoreAPI requests. `method` is `series`, `label_names`, or `label_values`; `result` is `success` or `error` |
| `vmbridge_store_request_duration_seconds{method}` | histogram | StoreAPI request duration |
| `vmbridge_store_series_per_request` | histogram | Series returned per `Series()` call |
| `vmbridge_store_samples_per_request` | histogram | Samples read per `Series()` call |
| `vmbridge_store_series_waiting` | gauge | Exports waiting for an export slot (`--store.max-concurrent-series`) |
| `vmbridge_store_exports_total` | counter | VictoriaMetrics exports (or series lookups) run for `Series()` calls |
| `vmbridge_store_coalesced_requests_total` | counter | `Series()` calls served by the export of a sibling shard request |
| `vmbridge_store_sort_spill_runs_total` | counter | Sorted runs that `Series()` calls spilled to disk |
| `vmbridge_store_merged_fragments_total` | counter | Series fragments from `reduce_mem_usage` exports that were merged |
| `vmbridge_store_native_export_fallbacks_total` | counter | `Series()` switched to the JSON export because the native export couldn't be decoded |

### Native histograms

Only with `--native-histograms`. `path` is `store` (StoreAPI answers) or `shipper` (blocks).

| Metric | Type | Description |
|---|---|---|
| `vmbridge_native_histogram_series_total{path,result}` | counter | Histograms rebuilt from `vmrange` buckets, counted per block window. `result` is `converted`, `skipped` (no buckets, or mixed or unsupported layouts), or `collision` (a plain series already has the histogram's name and labels) |
| `vmbridge_native_histogram_samples_total{path,result}` | counter | Histogram samples. `skipped` samples were incomplete or inconsistent, for example without a `_count` or with buckets that don't add up |

### Other

| Metric | Type | Description |
|---|---|---|
| `vmbridge_sidecar_api_requests_total{api,result}` | counter | Rules, Targets, and Metadata API requests. `api` is `rules`, `targets`, or `metadata` |
| `vmbridge_build_info{version,revision,goversion}` | gauge | Build information. Always `1` |

## Suggested alerts

```yaml
groups:
  - name: vm-thanos-bridge
    rules:
      # Data isn't reaching the bucket. Fires well before --shipper.max-catch-up (44h) is reached.
      - alert: VMBridgeShippingBehind
        expr: vmbridge_shipper_oldest_unshipped_window_age_seconds > 4 * 3600
        for: 15m
        labels: {severity: warning}

      # Windows that won't be shipped automatically. Use build-block to ship them while
      # VictoriaMetrics still has the data.
      - alert: VMBridgeWindowAbandoned
        expr: increase(vmbridge_shipper_windows_total{result="abandoned"}[1h]) > 0
        labels: {severity: critical}

      # Block builds or uploads failing. They're retried, but check the logs.
      - alert: VMBridgeWindowsFailing
        expr: increase(vmbridge_shipper_windows_total{result="failed"}[1h]) > 2
        labels: {severity: warning}

      # Thanos Query gets errors from the bridge.
      - alert: VMBridgeStoreErrors
        expr: |
          sum by (job, instance) (rate(vmbridge_store_requests_total{result="error"}[5m]))
            / sum by (job, instance) (rate(vmbridge_store_requests_total[5m])) > 0.05
        for: 10m
        labels: {severity: warning}

      # The native export couldn't be decoded, so the bridge switched to JSON. Not urgent:
      # check the logs after a VictoriaMetrics upgrade, and report it.
      - alert: VMBridgeNativeExportFallback
        expr: |
          increase(vmbridge_shipper_native_export_fallbacks_total[1h]) > 0
            or increase(vmbridge_store_native_export_fallbacks_total[1h]) > 0
        labels: {severity: info}
```

Also alert on the bridge being down or unready, as for any other target.

## Troubleshooting

**`vmbridge_shipper_oldest_unshipped_window_age_seconds` keeps growing.** Look at the shipper's log
lines (`component=shipper`) and at `vmbridge_shipper_windows_total{result="failed"}`:

- **Object storage errors** pause the whole shipper with backoff, up to `--shipper.max-backoff`. Check
  the bucket configuration and credentials.
- **Export errors** usually mean VictoriaMetrics' export limits are too low
  (`-search.maxExportSeries`, `-search.maxExportDuration`), or the export takes longer than
  `--vm.timeout`. Check which limit was reached before raising it. Shorter windows can help with
  long exports but may not reduce the number of matching series. Changing block duration requires
  a separate `--shipper.dir`; see [Configuration](configuration.md#building-and-shipping-blocks).
- **The bridge restarts during builds** (out of memory, or a short termination grace period). See
  [Performance and sizing](performance.md#memory) and
  [`--shipper.shutdown-upload-timeout`](configuration.md#building-and-shipping-blocks).

**Windows were abandoned.** The bridge was down, or failing, for longer than
`--shipper.max-catch-up`. The data is still queryable through the bridge until VictoriaMetrics'
retention removes it. Use [`build-block`](commands.md#build-block) to ship those windows before then.

**`vmbridge_store_series_waiting` is often above zero.** Queries wait for an export slot. Raise
`--store.max-concurrent-series` if VictoriaMetrics has CPU and memory to spare, or set a smaller
`--store.window` so fewer queries reach VictoriaMetrics.

**`vmbridge_store_sort_spill_runs_total` grows quickly.** Large `Series()` results are sorted on
disk. Raise `--store.sort-buffer-mb` if memory allows, and make sure `--store.tmp-dir` is on fast
storage.

**Thanos Query doesn't list the bridge, or shows it as unhealthy.** Check that Thanos Query can reach
the gRPC port, that the TLS settings match on both sides, and that `/-/ready` returns `OK`. The bridge
is only ready while VictoriaMetrics is.

**A query returns different numbers than Prometheus did.** First rule out
[expected differences](compatibility.md#limitations), such as MetricsQL rules or VictoriaMetrics'
value precision. Then run [`verify`](commands.md#verify) to compare the bridge with the shipped blocks
and with your Prometheus stack.
