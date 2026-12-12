# Changelog

All notable changes are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/). Before 1.0, minor versions may change flags,
metrics and the shipper state format; such changes are listed under **Changed** with upgrade notes.

To release: rename `Unreleased` to the new version with the date, then push a tag `vX.Y.Z`
(see `.github/workflows/release.yml`).

## [Unreleased]

## [0.1.0] - 2026-12-12

Initial release.

Tested with VictoriaMetrics v1.157.0 and v1.158.0 (single-node and cluster) and Thanos v0.42.4 and
v0.42.5. The container image is `ghcr.io/droppers/vm-thanos-bridge:v0.1.0` (linux/amd64,
linux/arm64); binaries for Linux and macOS are attached to the release. See the
[README](https://github.com/Droppers/vm-thanos-bridge/blob/v0.1.0/README.md) to get started and the
[documentation](https://github.com/Droppers/vm-thanos-bridge/blob/v0.1.0/docs/README.md) for
configuration, monitoring, and
[limitations](https://github.com/Droppers/vm-thanos-bridge/blob/v0.1.0/docs/compatibility.md#limitations).

[Unreleased]: https://github.com/Droppers/vm-thanos-bridge/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/Droppers/vm-thanos-bridge/releases/tag/v0.1.0
