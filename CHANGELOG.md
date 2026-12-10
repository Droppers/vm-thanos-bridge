# Changelog

All notable changes are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/). Before 1.0, minor versions may change flags,
metrics and the shipper state format; such changes are listed under **Changed** with upgrade notes.

To release: rename `Unreleased` to the new version with the date, then push a tag `vX.Y.Z`
(see `.github/workflows/release.yml`).

## [Unreleased]

First public release.

### Added

- `run`: serves recent data from a VictoriaMetrics single-node instance over the Thanos StoreAPI and
  InfoAPI (matchers, time ranges, `WithoutReplicaLabels`, server-side vertical sharding, limits,
  `SkipChunks`, label names and values). The shards of a vertically sharded query share one export.
- `run`: ships every closed window (2h by default) as a Thanos-compatible TSDB block to object
  storage. State survives restarts, the bucket is scanned so overlapping blocks are never uploaded,
  failures back off, replicas can build at staggered times, and windows are handed off to Store
  Gateway with a grace period. Chunks are cut per block window, so during the hand-off the bridge
  and Store Gateway return byte-identical chunks. Windows are read with VictoriaMetrics' native
  export (`--shipper.export-format`; falls back to the JSON export if it can't be decoded), and the
  fragments of a series are joined before encoding (`--shipper.coalesce-samples`).
- `run`: Thanos Rules (rules and alerts from vmalert), Targets (vmsingle or vmagent) and Metadata
  (vmsingle) APIs, like the Thanos sidecar proxies them from Prometheus.
- `promconfig-sync`: keeps a VictoriaMetrics scrape configuration in sync with the Prometheus
  Operator's generated configuration.
- `build-block`: builds (and optionally uploads) the block of one window (`-format`,
  `-coalesce-samples`, `-cpu-profile` and `-heap-profile` for comparisons).
- `verify`: continuous correctness checks, a differential fuzzer (bridge vs Store Gateway on the same
  windows; differences are rechecked to tell transient from persistent ones, `--replay` reruns
  reported cases) and query checks (Thanos Query vs Query Frontend, and vs a reference stack).
- `version` and the `vmbridge_build_info` metric.
- VictoriaMetrics cluster support: `--vm.url` can point at vmselect
  (`/select/<tenant>/prometheus`). Requests are sent with `deny_partial_response=1` and partial
  responses are errors (no incomplete label/series answers or blocks when vmstorage nodes are
  unavailable), readiness uses vmselect's `/health`, and the Targets API is disabled by default for
  vmselect URLs. The smoke test runs against single-node and cluster.
- `run`: TLS and mutual TLS for the gRPC server (`--grpc.tls-cert`, `--grpc.tls-key`,
  `--grpc.tls-client-ca`, `--grpc.tls-min-version`, default TLS 1.3). Certificates and the client CA
  are reloaded when their files change. The cluster smoke test runs with mutual TLS.
- `run`: interrupted uploads resume instead of rebuilding the window. A built block is kept in
  `--shipper.dir` across restarts and uploaded with the same ULID; files an earlier attempt stored
  completely are skipped (`vmbridge_shipper_upload_resumed_bytes_total`). On shutdown, an upload in
  progress may finish first (`--shipper.shutdown-upload-timeout`, default 5m; a second signal stops
  right away).
- `run`: Series() reads VictoriaMetrics' native export too (`--store.export-format`, default
  `native`, falling back to `json` like the shipper; `vmbridge_store_native_export_fallbacks_total`).
  Samples outside the requested range are dropped and a series' fragments joined before encoding;
  the chunks are identical to the JSON export's.
