# Data dropped / undecodable records

**Alerts:** `SignalyardDataDropped` (critical), `SignalyardUndecodableRecords`
(critical)
**Owner:** internal-observability

## What it means

Data was permanently discarded by a consumer:

- `SignalyardDataDropped`: storage rejected items with a non-retryable error,
  or the metrics decoder cannot represent them. The `reason` label says which:
  - `mapper_parsing_exception`, `illegal_argument_exception`, `status_400`:
    OpenSearch refused a document (mapping conflict, field too large).
  - `status_400` on `signal="metrics"`: Prometheus refused samples, usually
    older than the out-of-order window (30 m) or with invalid labels.
  - `delta_temporality`, `exponential_histogram`: OTLP metric types the
    remote-write path does not convert (documented limitation).
  - `no_recorded_value`: staleness markers; harmless.
- `SignalyardUndecodableRecords`: a Kafka record on an `otlp-*` topic was not
  OTLP protobuf. Everything in it was skipped so the partition is not blocked.

## Impact

Loss of the affected items. Everything else continues to flow.

## Diagnose

```promql
sum by (signal, reason) (increase(signalyard_consumer_items_dropped_total[1h]))
sum by (signal) (increase(signalyard_consumer_decode_errors_total[1h]))
```

```bash
kubectl -n signalyard logs deploy/consumer-logs --since=1h | grep -E 'dropped|decode failed'
```

Decode errors log the topic, partition and offset. Inspect the record:

```bash
kubectl -n signalyard exec signalyard-dual-0 -- bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic otlp-logs --partition <p> --offset <o> --max-messages 1
```

## Mitigate

- Mapping conflicts: find the producing `service.name` in the consumer log
  and fix the attribute type at the source; the `attributes` field is
  `flat_object`, so conflicts can only come from promoted top-level fields.
- Old metric samples: a consumer was down longer than the out-of-order window.
  Raise `storage.tsdb.out_of_order_time_window` if long outages must be
  backfilled.
- Undecodable records: something other than the Collector is producing to the
  topic. Find it by `client.id` in broker request logs and stop it; restrict
  topic ACLs.
- Delta metrics: configure the sending SDK for cumulative temporality, or add
  a `deltatocumulative` processor to the Collector.

## Verify

`increase(signalyard_consumer_items_dropped_total[5m])` returns to 0.
