# Under-replicated partitions / broker missing

**Alerts:** `SignalyardKafkaUnderReplicatedPartitions` (critical),
`SignalyardKafkaBrokerMissing` (warning)
**Owner:** internal-observability

## What it means

Some partitions of the `otlp-*` topics have fewer in-sync replicas than their
replication factor (3), usually because a broker is down, restarting, or too
slow to keep up with replication.

## Impact

Topics use `min.insync.replicas=2` and the Collector produces with `acks=all`.
With one replica out, writes still succeed. If a second replica of the same
partition drops out, produce requests to that partition fail with
`NOT_ENOUGH_REPLICAS`; the Collector returns errors to senders (its queue waits
for the Kafka result), and senders that retry will back off. No acknowledged
data is lost as long as one in-sync replica survives
(`unclean.leader.election.enable=false`).

## Diagnose

```bash
kubectl -n signalyard get pods -l strimzi.io/cluster=signalyard
kubectl -n signalyard get kafka signalyard -o jsonpath='{.status.conditions}'
kubectl -n signalyard exec signalyard-dual-0 -- \
  bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions
```

```promql
kafka_brokers
sum by (topic) (kafka_topic_partition_under_replicated_partition)
```

- Broker pod not Running/Ready: check `kubectl describe pod`, OOMKilled
  (limit is 900Mi), PVC binding, node disk space.
- All brokers up but URP persists: a follower cannot keep up. Check broker
  logs for `ReplicaFetcherThread` errors and disk I/O on the node.

## Mitigate

- Crashed broker: Strimzi recreates the pod; wait for it to rejoin. Replicas
  catch up on their own.
- Repeated OOMKill: raise `resources.limits.memory` in the `KafkaNodePool`.
- Do not enable unclean leader election to "fix" offline partitions: it
  trades availability for silent data loss.

## Verify

`kafka_topic_partition_under_replicated_partition` is 0 for every partition and
`kafka_brokers` is 3.
