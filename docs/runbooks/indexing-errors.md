# Indexing errors (storage write retries)

**Alert:** `SignalyardIndexingErrors` (warning)
**Owner:** internal-observability

## What it means

Consumers are retrying storage writes: OpenSearch bulk requests or items got
`429`/`5xx`/timeouts, or Prometheus remote write got `429`/`5xx`. Consumers
retry with exponential backoff (100 ms to 5 s) and do not commit Kafka offsets
until the batch is stored, so nothing is lost, but lag grows.

## Diagnose

```promql
sum by (signal) (rate(signalyard_consumer_write_retries_total[5m]))
histogram_quantile(0.99, sum by (signal, le) (rate(signalyard_consumer_write_duration_seconds_bucket[5m])))
```

```bash
kubectl -n signalyard logs deploy/consumer-logs --since=10m | grep -v '"INFO"'
curl -s localhost:29200/_cluster/health?pretty
curl -s 'localhost:29200/_cat/thread_pool/write?v&h=node_name,active,queue,rejected'
curl -s 'localhost:29200/_nodes/stats/jvm?filter_path=**.heap_used_percent'
curl -s localhost:29200/_nodes/hot_threads
```

- `rejected` growing in the write thread pool: OpenSearch is overloaded.
- Heap above ~85% with long GCs: OpenSearch needs more memory.
- Cluster `red`: an index has unassigned primaries; see `_cluster/allocation/explain`.
- Toxiproxy left with a latency toxic after a chaos run:
  `kubectl -n signalyard exec deploy/toxiproxy -- /toxiproxy-cli list`.

## Mitigate

- Overload: reduce concurrency (`BULK_CONCURRENCY`) or bulk size (`BULK_DOCS`)
  on the consumers, or add OpenSearch capacity. Raising concurrency against an
  overloaded cluster makes it worse.
- Leftover chaos toxic: `scripts/chaos/slow-opensearch.sh --clear`.
- Prometheus: check `prometheus_tsdb_head_series` and remote-write receiver
  errors in its logs.

## Verify

Retry rate returns to zero and consumer lag drains.
