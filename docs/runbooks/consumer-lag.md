# Consumer lag / consumer stalled / pipeline latency high

**Alerts:** `SignalyardConsumerLagHigh` (warning), `SignalyardConsumerStalled`
(critical), `SignalyardPipelineLatencyHigh` (warning)
**Owner:** internal-observability

## What it means

A consumer group (`signalyard-logs`, `signalyard-traces`, `signalyard-metrics`)
is behind the head of its topic. Lag is counted in Kafka records; one record is
one OTLP batch from the Collector (2,000–4,000 items). `Stalled` means lag is
non-zero and the group has committed nothing for 5 minutes.

## Impact

Telemetry for that signal reaches OpenSearch/Prometheus late, so dashboards,
alerts that depend on it and the query API show stale data. Nothing is lost
while the lag is shorter than topic retention (6 h, `retention.ms=21600000`).
Past that, Kafka deletes unconsumed data.

## Diagnose

1. Which group and how far behind, and is it growing?
   ```promql
   sum by (consumergroup, topic) (kafka_consumergroup_lag_sum)
   deriv(sum by (consumergroup) (kafka_consumergroup_lag_sum)[10m:])
   ```
2. Are consumers running and assigned partitions?
   ```bash
   kubectl -n signalyard get pods -l app.kubernetes.io/name=signalyard-consumer
   kubectl -n signalyard logs deploy/consumer-logs | grep -E 'partitions (assigned|revoked|lost)'
   ```
3. Is storage the bottleneck? Write latency and retries per signal:
   ```promql
   histogram_quantile(0.99, sum by (signal, le) (rate(signalyard_consumer_write_duration_seconds_bucket[5m])))
   sum by (signal) (rate(signalyard_consumer_write_retries_total[5m]))
   ```
   High write latency or retries → go to [indexing-errors.md](indexing-errors.md).
4. Is a batch stuck? `signalyard_consumer_batch_in_flight == 1` for a long
   time on one `k8s_pod` means that pod is retrying one batch forever.
5. Are consumers CPU-bound? `rate(process_cpu_seconds_total{app_stage="consumer"}[5m])`
   against the pod CPU request. Profile with
   `kubectl -n signalyard port-forward <pod> 9464` and
   `go tool pprof http://localhost:9464/debug/pprof/profile?seconds=30`.

## Mitigate

- Storage slow or rejecting: fix storage first; adding consumers adds load.
- Consumers CPU-bound and storage healthy: scale the signal's Deployment, up to
  the partition count (6):
  `kubectl -n signalyard scale deploy/consumer-logs --replicas=4`.
- A consumer pod wedged: delete it. Its uncommitted batch is redelivered to
  another member and deduplicated (document IDs / Prometheus sample identity),
  so this is safe.
- Lag approaching retention: raise retention on the topic before data ages out:
  edit `spec.config.retention.ms` of the `KafkaTopic`.

## Verify

Lag trends to zero and `signalyard_consumer_items_written_total` rate matches
the Collector's `otelcol_receiver_accepted_*` rate.
