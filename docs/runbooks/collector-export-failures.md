# Collector export failures

**Alert:** `SignalyardCollectorExportFailures` (warning)
**Owner:** internal-observability

## What it means

The edge Collector's Kafka exporter failed to write batches after its own
retries (`retry_on_failure`, up to 120 s). Because the sending queue runs with
`wait_for_result: true`, the failure is returned to the OTLP sender instead of
being dropped silently.

## Impact

Senders receive `UNAVAILABLE` and must retry. SDKs and agents with retry
enabled will buffer and retry; ones without retry lose that data. Nothing
already acknowledged to a sender is lost.

## Diagnose

```promql
sum by (k8s_pod) (rate(otelcol_exporter_send_failed_log_records_total[5m]))
histogram_quantile(0.99, sum by (le) (rate(otelcol_kafka_exporter_write_latency_seconds_bucket[5m])))
sum by (k8s_pod) (rate(otelcol_receiver_refused_log_records_total[5m]))
```

```bash
kubectl -n signalyard logs deploy/otelcol --since=10m | grep -i error
```

Common causes:

- Kafka partitions below `min.insync.replicas` → see
  [under-replicated-partitions.md](under-replicated-partitions.md).
- Topic missing (topics are not auto-created): `kubectl -n signalyard get kafkatopics`.
- Message too large: Collector batches up to 4,000 items and
  `max_message_bytes: 4000000`; topic and broker limits are 4 MiB.

## Mitigate

Restore Kafka write availability. If the Collector is memory-limited
(`otelcol_receiver_refused_*` rising with memory_limiter logs), raise its
memory limit or add replicas behind the Service.

## Verify

`otelcol_exporter_send_failed_*` stops increasing and
`otelcol_exporter_sent_*` matches `otelcol_receiver_accepted_*`.
