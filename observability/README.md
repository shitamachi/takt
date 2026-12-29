# Takt telemetry

Scrape the admin port of **each voter** every 15 seconds at `/metrics`. Assign one distinct Prometheus job per cluster, preserve the target instance label and avoid putting a load balancer between a scrape and its target. Keep access restricted to the monitoring network. The multi-group exporter publishes cached families asynchronously. Standalone uses shard 1. Multi-Raft adds shard 0 and uses `shard="node"` for shared RPC ingress. Pool gauges have no shard label.

Import each JSON in [grafana](grafana) into Grafana and select your Prometheus data source, job and instances. The scheduling queries count leader or standalone replicas once. The process and storage charts show physical per-replica costs. A percentile requires observations in the selected interval. Circuit trips are estimated from samples, so rapid state changes can be missed. Monitor conditions use policy codes. Kinds beyond the first 64 share an overflow bucket.

Load both files under `prometheus/*-rules.yaml` using Prometheus `rule_files`. Recording rules run every 30 seconds. Alert thresholds are starting points. Tune lag, backlog slope, sync p99 and snapshot time for your storage and workload. The no-leader rule needs a reporting replica. Add target-down and missing-job alerts for your own service discovery. Session loss looks back one hour to avoid firing on never-used shards.

```sh
promtool check rules observability/prometheus/*-rules.yaml
promtool test rules observability/prometheus/rules-test.yaml
python3 observability/verify.py 1.prom 2.prom 3.prom
```

Capture the three files from the same loaded cluster after a worker completion and resource acquisition. The [benchmark](../docs/benchmarks.md) does this automatically. To also execute the panel expressions set `PROM_URL` to the local Prometheus base URL and use job name `takt` for the test.
