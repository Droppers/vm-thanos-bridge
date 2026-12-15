# Development

You need the Go version in [`go.mod`](../go.mod). The smoke and end-to-end tests also need Docker,
`curl`, and Python 3; the smoke test additionally needs `thanos` and `jq` on your `PATH`.

## Make targets

| Target | Description |
|---|---|
| `make build` | Builds `bin/vm-thanos-bridge` and `bin/loadgen`, a synthetic data generator |
| `make test` | Runs the Go tests |
| `make bench` | Benchmarks chunk encoding, native export decoding, and block building |
| `make smoke` | Checks live queries and shipped blocks against a real VictoriaMetrics and Thanos |
| `make e2e` | Ships synthetic data and checks that Thanos can compact, downsample, and verify the blocks |
| `make shardcheck` | Compares the bridge's sharding hash with Thanos' implementation on random inputs |
| `make proto` | Regenerates `pkg/thanospb` from the `.proto` files of the Thanos version pinned in `hack/gen-thanospb.sh`, with the generator versions pinned in the Makefile |
| `make proto-check` | Runs `make proto` and fails if the result differs from the committed code |
| `make linux` | Cross-compiles Linux binaries for `amd64` and `arm64` |
| `make image` | Builds a container image for the host architecture |
| `make push REGISTRY=ghcr.io/<you> TAG=<tag>` | Builds and pushes a multi-architecture image |
| `make dist` | Builds release archives for Linux and macOS, `amd64` and `arm64`, with checksums |

## Tests

**Unit tests** (`make test`, or `go test -race ./...` as in CI) cover the decoders, the chunk
encoder, the block builder, the store, and the shipper. The shipper's failure-injection tests check
the [shipping guarantees](how-it-works.md#shipping-guarantees).

**Live tests** compare the native and JSON exports against a real VictoriaMetrics, and check a
staleness marker at a hand-off boundary. They're skipped unless these variables are set:

| Variable | Description |
|---|---|
| `VMBRIDGE_TEST_VM_URL` | VictoriaMetrics URL, as for `--vm.url` |
| `VMBRIDGE_TEST_IMPORT_URL` | `/api/v1/import` of single-node, or of `vminsert` |
| `VMBRIDGE_TEST_FLUSH_URL` | Optional: single-node `/internal/force_flush` |
| `VMBRIDGE_TEST_WRITE_URL` | Hand-off test: Prometheus remote write (`/api/v1/write`) of single-node, or of `vminsert` |
| `VMBRIDGE_TEST_HANDOFF_START` | Hand-off test: start of the 2-hour window holding the smoke test's data, in Unix milliseconds |

**The smoke test** (`make smoke`) starts VictoriaMetrics in Docker, runs the bridge and Thanos, and
checks that the same samples come back through the live bridge and through Store Gateway after
shipping. It also runs the live tests. Options:

- `VM_MODE=cluster` runs `vmselect`, `vminsert`, and two `vmstorage` nodes instead of single-node.
- `GRPC_TLS=1` serves the bridge's gRPC with mutual TLS, and Thanos Query connects with a client
  certificate.
- `VM_VERSION` sets the VictoriaMetrics version (default v1.158.0).

**The end-to-end test** (`make e2e`) imports `DAYS` days (default 3) of `SERIES` synthetic series
(default 20,000) into VictoriaMetrics, builds and uploads them as 2-hour blocks, and runs a one-shot
Thanos v0.42.5 compactor that halts on any error. It then verifies the bucket and checks that every
sample arrived. With `DAYS=4` or more (CI uses 4), the data spans a full 48-hour compaction range, and
the test also checks that it was compacted and downsampled to 5 minutes.

## CI

[GitHub Actions](../.github/workflows/ci.yml) runs on pull requests and pushes to `main`:

- `go vet` and the race-enabled tests,
- `make proto-check`, so the generated protobuf code always matches its sources and generators,
- the smoke test against single-node (plaintext gRPC) and cluster (mutual TLS),
- `helm lint` and `helm template` for the Helm examples, and
- the native export check against older VictoriaMetrics releases.

To run the longer compaction and downsampling test on GitHub, run the CI workflow manually with
`compaction` enabled.

## Releases

1. Rename `Unreleased` in [CHANGELOG.md](../CHANGELOG.md) to the new version and date.
2. Push a tag `vX.Y.Z`.

The [release workflow](../.github/workflows/release.yml) runs the tests, builds the archives, pushes
the multi-architecture image to `ghcr.io`, and creates the GitHub release with the changelog section
as its notes.

## Code layout

| Path | Contents |
|---|---|
| `cmd/vm-thanos-bridge` | The commands and their flags |
| `cmd/loadgen` | Synthetic data generator for tests and benchmarks |
| `pkg/vm` | VictoriaMetrics client, JSON and native export decoding |
| `pkg/store` | The StoreAPI and InfoAPI: `Series()`, label names and values, sharding |
| `pkg/shipper` | Window scheduling, state, bucket scan, uploads, and the hand-off |
| `pkg/blockbuilder` | Builds TSDB blocks from exported series |
| `pkg/extsort` | External sort with spilling, and joining of series fragments |
| `pkg/xorchunk` | Prometheus XOR chunk encoding |
| `pkg/shard` | The vertical sharding hash |
| `pkg/sidecarapi` | The Rules, Targets, and Metadata APIs |
| `pkg/promconfig` | `promconfig-sync` |
| `pkg/verify` | The differential fuzzer and query checks of `verify` |
| `pkg/tlsconfig` | gRPC TLS with certificate reloading |
| `pkg/thanospb` | Go code generated from Thanos' `.proto` files |
| `internal/logging` | The `log/slog` logger (logfmt), and an adapter for libraries that take a go-kit logger |
| `internal/nativetest` | A native export encoder for tests |
| `test/` | The smoke and end-to-end scripts |
| `hack/` | Code generation, the sharding cross-check, test certificates (`gencerts`), and the release notes script |
