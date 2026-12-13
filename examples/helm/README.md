# Helm examples for VictoriaMetrics

These examples assume you already have Thanos Query, Store Gateway, Compactor,
and a bucket. They don't install or manage those components. The examples pin
the bridge to the published `v0.1.0` image; they don't use a development tag.

| VictoriaMetrics setup | Example |
|---|---|
| New [`victoria-metrics-single`](#new-victoria-metrics-single-install) release | Add a bridge sidecar to each VictoriaMetrics pod. |
| Existing `VMSingle`, including [`victoria-metrics-k8s-stack`](#existing-victoriametrics-install) | Run one standalone bridge against the `VMSingle` Service. |
| Existing `VMCluster`, from `victoria-metrics-k8s-stack` or `victoria-metrics-cluster` | Run one standalone bridge per tenant, against `vmselect`. |

Run the commands from `examples/helm`. Use your intended Kubernetes context and
a namespace with a default StorageClass (or set one in the values). Put a
[Thanos object-store config](https://thanos.io/tip/thanos/storage.md) in a Secret
in the **bridge's namespace**. Use the same bucket and prefix as the Store
Gateway and Compactor that should read these blocks. For an isolated test, use
a separate bucket or prefix and point your test Thanos components there. Don't
put credentials in Helm values.

```sh
# Create the monitoring namespace first if it does not exist.
kubectl -n monitoring create secret generic vm-objstore --from-file=bucket.yaml=/path/to/bucket.yaml
```

## New `victoria-metrics-single` install

This example installs two independent VictoriaMetrics replicas. Each scrapes
the same localhost target, keeps 3 days of data, and runs its own bridge. VM
data and bridge state occupy separate directories on each replica's PVC. Use
this on fresh PVCs: the values change the path to the VM data within the claim.

```sh
helm upgrade --install vm-single victoria-metrics-single \
  --repo https://victoriametrics.github.io/helm-charts --version 0.53.0 \
  -n monitoring -f victoria-metrics-single/values.yaml --wait
```

The upstream chart's `extraObjects` creates a headless Service for Thanos.
Add this endpoint to your existing Query (keep the Store Gateway endpoint):

```text
--endpoint=dnssrv+_grpc._tcp.vm-single-bridge.monitoring.svc.cluster.local
--query.replica-label=vm_replica
```

The bridge adds `vm_replica` so Thanos can deduplicate these two independently
scraped copies. To merge their blocks, use `--deduplication.replica-label=vm_replica`
and `--deduplication.func=penalty` on Compactor. Use `prometheus_replica` instead
only if you want to match an existing Prometheus/Thanos setup; keep the label
name consistent across the bridge, Query, and Compactor. Give independent
sources different `vm_source` labels so their streams aren't merged.

## Existing VictoriaMetrics install

Leave the VictoriaMetrics release and Operator-managed resources unchanged.
The small chart in [`standalone/`](standalone/) installs just a bridge
StatefulSet with its own PVC and a headless Service. Uninstalling or upgrading
it doesn't change the monitoring stack. One bridge means live data is
temporarily unavailable through Thanos if that bridge is down; Store Gateway
can still serve blocks that were already uploaded.

Find the actual VictoriaMetrics Services with `kubectl -n <vm-namespace> get svc`.
Set `vmURL` in a copy of the matching example values file (or override it with
`--set-string vmURL=...`). Use the `VMSingle` Service directly, or the `vmselect`
Service with `/select/<tenant>/prometheus` for a cluster. Use a Service name that
resolves from the bridge namespace and is reachable under your NetworkPolicies.

```sh
# VMSingle (including victoria-metrics-k8s-stack)
helm upgrade --install bridge-vmsingle ./standalone -n monitoring \
  -f values-vmsingle.yaml --set-string vmURL=http://vmsingle-example.monitoring.svc:8429 --wait

# VMCluster (choose this instead for a cluster; example tenant 0)
helm upgrade --install bridge-tenant-0 ./standalone -n monitoring \
  -f values-vmcluster.yaml --set-string vmURL=http://vmselect-example.monitoring.svc:8481/select/0/prometheus --wait
```

For other tenants, use a unique release name and the matching tenant URL.
The bridge adds `vm_source=<namespace>/<release>` to distinguish streams in
Thanos. No replica label is needed: `vmselect` replicas read the same backend,
so don't add a shipper per `vmselect` pod. Optionally set `targetsURL` to
`vmagent` and `rulesURL` to `vmalert` if you want those APIs exposed by Thanos.
The examples assume VictoriaMetrics retention is **longer** than the bridge's
48-hour read window. Check [retention and timing](../../docs/configuration.md#retention-and-timing)
before connecting to an existing deployment. Use a new release/PVC if changing
the source or tenant, and don't reuse a shipper directory for a different bucket.

Add `--endpoint=dnssrv+_grpc._tcp.<bridge-release>.monitoring.svc.cluster.local`
to Thanos Query. Adjust the endpoint if your cluster uses a different DNS suffix.
These examples use plaintext StoreAPI within the cluster; for other
environments see [gRPC TLS settings](../../docs/configuration.md#network-and-tls).

## Verify and roll back

```sh
# The sidecar example; for standalone use the bridge release name instead of vm-single.
kubectl -n monitoring rollout status statefulset/vm-single --timeout=5m
kubectl -n monitoring logs vm-single-0 -c bridge --tail=80
kubectl -n monitoring port-forward pod/vm-single-0 10902:10902
```

1. Check `http://localhost:10902/-/ready` and `/metrics`. On Thanos Query's
   **Stores** page, expect two replica endpoints for the sidecar example and
   one per standalone release. Run `up{vm_source="vm-single"}` for the
   sidecar example, or query a metric you know the standalone source has
   (its `vm_source` is `<namespace>/<release>`).
2. Verify an `uploaded block` log for a full 2h window. By default shipping
   starts 30 minutes after the window closes (another 30 minutes for the
   second sidecar replica), and a fresh shipper doesn't ship old windows by
   default. Watch memory and restarts during the export, not just at startup.
3. After Store Gateway syncs, query data from the uploaded window once the
   bridge's hand-off grace period ends to confirm the historical read path.

Use `helm history <release> -n monitoring` and `helm rollback` for compatible
revisions of the **example release**. Don't delete PVCs or bucket objects for
an image rollback. If you're already shipping, keep your existing external labels
for an in-place upgrade: changing them creates a different stream in Thanos.
If the two versions don't understand the same shipper state,
keep the old directory intact and plan the state change separately; see
[shipping configuration](../../docs/configuration.md#building-and-shipping-blocks).
