# Documentation

The [README](../README.md) explains what the bridge is and how to get started. These pages go into
more depth.

| Page | What it covers |
|---|---|
| [How it works](how-it-works.md) | Serving queries, building and shipping blocks, the hand-off to Store Gateway, query sharding, and what the shipper guarantees |
| [Configuration](configuration.md) | Every `run` flag, retention and timing, high availability, VictoriaMetrics cluster, TLS, and running on Kubernetes |
| [Commands](commands.md) | `promconfig-sync`, `build-block`, `verify`, and `version` |
| [Monitoring](monitoring.md) | Endpoints, metrics, suggested alerts, and troubleshooting |
| [Performance and sizing](performance.md) | Where CPU and memory go, measurements, and tuning |
| [Native histograms](native-histograms.md) | Serving VictoriaMetrics' `vmrange` histograms as native histograms |
| [Compatibility and limitations](compatibility.md) | Tested versions, the APIs the bridge relies on, and where results differ from Prometheus |
| [Development](development.md) | Building, testing, CI, and releases |

Flag defaults on these pages match the current code. Run `vm-thanos-bridge <command> --help` to see
the defaults of the version you're running.
