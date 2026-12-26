# Changelog

All notable changes are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/). Before 1.0, minor versions may change flags,
metrics and the shipper state format; such changes are listed under **Changed** with upgrade notes.

To release: rename `Unreleased` to the new version with the date, then push a tag `vX.Y.Z`
(see `.github/workflows/release.yml`).

## [Unreleased]

## [0.1.2] - 2026-12-26

Tested with VictoriaMetrics v1.158.0 (single-node and cluster) and Thanos v0.42.5. The container
image is `ghcr.io/droppers/vm-thanos-bridge:v0.1.2`.

### Added

- `vmbridge_shipper_ready`, and an alert for a shipper that can't start.

### Changed

- `--store.tmp-dir`: the bridge only uses, and empties, its own `vmbridge-store` subdirectory.
- Arguments that aren't flags are rejected. The flags after them used to be ignored silently, for
  example after `--shipper.scan-bucket false` instead of `--shipper.scan-bucket=false`.
- The bucket scan skips blocks created before the retention, and is repeated before a window is
  shipped late.

### Fixed

- `--store.tmp-dir` deleted everything in the directory it pointed to.
- Windows that closed while a new bridge couldn't use the bucket yet, or between a corrupt state file
  and the first sync, were never shipped.
- A window that failed was taken for shipped after Compactor had merged the blocks around it and the
  bridge restarted. Without a restart, shipping it late uploaded an overlapping block, which halts
  Compactor. Such windows are now abandoned, and stay queryable from VictoriaMetrics. While Compactor
  may be merging the blocks around a missing window, the bridge waits before it ships that window.
- The shipping metrics looked healthy while the start-up checks kept failing.
- Windows older than the retention after a long downtime weren't counted as abandoned.
- The first `abandoned` window didn't trigger the suggested alert: all results of
  `vmbridge_shipper_windows_total` now exist from the start.
- A damaged local block paused all shipping until a restart. It's now built again.
- After a clock that was ahead was corrected, windows recorded as empty were never built, windows
  could be shipped twice, and a bridge first started with such a clock shipped nothing.
- Label values with invalid UTF-8 made every query that returned them fail.
- `LabelValues` returned nothing for label names with characters such as `/` or a space.
- `label!~".*"` returned series. It matches nothing in Prometheus.
- `verify` logged passwords in URLs.

## [0.1.1] - 2026-12-14

Tested with VictoriaMetrics v1.158.0 (single-node and cluster) and Thanos v0.42.5. The container
image is `ghcr.io/droppers/vm-thanos-bridge:v0.1.1`.

### Added

- Helm examples (`examples/helm`): the bridge as a sidecar in the `victoria-metrics-single` chart,
  and a standalone chart for an existing `VMSingle` or, per tenant, `VMCluster`.

### Changed

- The shipper state is bound to its bucket and prefix, external labels, and block duration, with a
  marker file under `vmbridge-state/` in the bucket. The bridge needs read and write access there.
- Each window is exported in one request.
- StoreAPI requests that the caller cancels no longer count as failures:
  `vmbridge_store_requests_total` has `result="canceled"` for them and `result="deadline_exceeded"`
  for timeouts, and they return gRPC `Canceled` or `DeadlineExceeded` instead of `Unavailable`.

### Removed

- `--shipper.export-shards` and `--shipper.series-per-shard` (`run`), and `--shards`
  (`build-block`).

### Fixed

- Blocks could miss series: the sharded window export relied on a metric-name listing that
  VictoriaMetrics can silently cap. An export that fails now fails the window instead of uploading
  an incomplete block.
- A block with the same external labels that only partly covers a window is reported, and the
  window stays queryable from VictoriaMetrics instead of getting an overlapping block. Partial
  uploads from failed attempts are resumed or deleted.
- During a hand-off, the StoreAPI only reproduces the block's chunk cuts for windows this bridge
  uploaded itself.
- Label-only `Series()` calls fail when VictoriaMetrics marks a series response as partial.
- On shutdown, the gRPC server stops within 5 seconds.

## [0.1.0] - 2026-12-12

Initial release.

Tested with VictoriaMetrics v1.157.0 and v1.158.0 (single-node and cluster) and Thanos v0.42.4 and
v0.42.5. The container image is `ghcr.io/droppers/vm-thanos-bridge:v0.1.0` (linux/amd64,
linux/arm64); binaries for Linux and macOS are attached to the release. See the
[README](https://github.com/Droppers/vm-thanos-bridge/blob/v0.1.0/README.md) to get started and the
[documentation](https://github.com/Droppers/vm-thanos-bridge/blob/v0.1.0/docs/README.md) for
configuration, monitoring, and
[limitations](https://github.com/Droppers/vm-thanos-bridge/blob/v0.1.0/docs/compatibility.md#limitations).

[Unreleased]: https://github.com/Droppers/vm-thanos-bridge/compare/v0.1.2...HEAD
[0.1.2]: https://github.com/Droppers/vm-thanos-bridge/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/Droppers/vm-thanos-bridge/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/Droppers/vm-thanos-bridge/releases/tag/v0.1.0
