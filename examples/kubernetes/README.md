# Kubernetes example

Two replicas of VictoriaMetrics single-node with vmalert and vm-thanos-bridge, for a cluster that
already runs Thanos (Query, Store Gateway, Compactor) on object storage. Each pod scrapes all
targets, keeps 3 days locally, and ships 2h blocks to the bucket; Thanos Query reads recent data
from the bridges and older data from Store Gateway, and deduplicates the replicas.

| File | Contents |
|---|---|
| `statefulset.yaml` | Pods with `victoriametrics`, `vmalert` and `bridge` containers, one PVC per replica |
| `service.yaml` | Headless service; Thanos Query discovers the replicas through DNS SRV |
| `scrape-config.yaml` | Example scrape configuration (the replicas, and pods annotated `prometheus.io/scrape`) |
| `rules.yaml` | Example rule groups for vmalert |
| `objstore-secret.yaml` | Object storage configuration (placeholders) |
| `rbac.yaml` | Service account and permissions for Kubernetes service discovery |
| `pdb.yaml` | At most one replica down during voluntary disruptions |

## Deploy

1. Put your bucket configuration in `objstore-secret.yaml` (the same bucket Store Gateway and
   Compactor use; [format](https://thanos.io/tip/thanos/storage.md)), or create the secret
   `vm-objstore` (key `bucket.yaml`) yourself and drop the file from `kustomization.yaml`.
2. Adjust `scrape-config.yaml`, `rules.yaml` and the resources in `statefulset.yaml`, and pin the
   bridge image to a release instead of `latest`.
3. Apply:

   ```sh
   kubectl create namespace monitoring
   kubectl apply -k .
   ```

4. Point Thanos Query at the replicas and deduplicate on their replica label:

   ```sh
   thanos query \
     --endpoint=dnssrv+_grpc._tcp.vm.monitoring.svc.cluster.local \
     --query.replica-label=prometheus_replica \
     ...
   ```

5. Let the Compactor deduplicate the replicas' blocks with the penalty algorithm. Its default merge
   interleaves the samples of both replicas, which can make counters go down in compacted data
   (false spikes in `rate()`):

   ```sh
   thanos compact \
     --deduplication.replica-label=prometheus_replica \
     --deduplication.func=penalty \
     ...
   ```

## Check

```sh
kubectl -n monitoring get pods -l app.kubernetes.io/name=vm
kubectl -n monitoring port-forward pod/vm-0 10902   # bridge: /metrics, /-/ready
```

Thanos Query's *Stores* page lists `prometheus_replica="vm-0"` and `"vm-1"` as sidecars. The first
block, for the 2h window the pod started in, is uploaded 30 minutes after that window ends (vm-1
30 minutes later); the
`vmbridge_shipper_*` metrics show the progress. Rules, alerts, targets and metric metadata appear on
the corresponding Thanos Query pages.

## Adapting

- **Retention.** VictoriaMetrics' `-retentionPeriod` (3d) must exceed the bridge's `--store.retention`
  (48h), which must exceed the catch-up period plus one window, the upload delay, and the stagger:
  44h + 2h + 30m + 30m = 47h on vm-1. The bridge refuses to start otherwise.
- **Prometheus Operator.** To scrape exactly what an existing Prometheus scrapes, generate the
  scrape configuration from the operator's secret with `vm-thanos-bridge promconfig-sync` (an init
  container plus a sidecar writing to a shared `emptyDir`) instead of `scrape-config.yaml`. Use the
  same replica label as the operator (`prometheus_replica`), so Thanos deduplication and dashboards
  keep working.
- **Alerting.** Replace `-notifier.blackhole` with `-notifier.url=` pointing at Alertmanager.
- **Sizing.** VictoriaMetrics' memory grows with the number of active series; start with the limits
  in `statefulset.yaml` and adjust to `process_resident_memory_bytes`. The bridge's memory depends on
  label cardinality during block builds, not on sample count.
