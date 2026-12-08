# Quickstart with Docker Compose

VictoriaMetrics, vmalert, vm-thanos-bridge and Thanos (Query, Store Gateway, Compactor) on one
machine. VictoriaMetrics scrapes the stack itself; the bridge serves the recent data to Thanos Query
and ships blocks to a local bucket, where Store Gateway and Compactor take over.

```sh
docker compose up -d
```

Then open Thanos Query at <http://localhost:10902>:

- **Query:** e.g. `rate(vm_rows_inserted_total[5m])` or the recording rule `job:up:sum`.
- **Stores:** the bridge appears as a sidecar with `prometheus_replica="vm-0"`. After about 15
  minutes the Store Gateway has its first block (the bridge ships 10-minute windows here, 1 minute
  after they close; production setups keep the 2h default).
- **Rules / Alerts / Targets:** served by the bridge from vmalert and VictoriaMetrics.

VictoriaMetrics' own UI is at <http://localhost:8428/vmui>.

To run a locally built bridge instead of the published image:

```sh
make -C ../.. image TAG=dev
BRIDGE_IMAGE=vm-thanos-bridge:dev docker compose up -d
```

Clean up (including all data): `docker compose down -v`.

| File | Contents |
|---|---|
| `compose.yaml` | The services |
| `scrape.yaml` | Scrape configuration for VictoriaMetrics |
| `rules.yaml` | Example recording and alerting rules for vmalert |
| `bucket.yaml` | Object storage configuration (local directory; S3, GCS, Azure, ... in real setups) |
