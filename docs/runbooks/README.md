# Runbooks

Owner of every Signalyard alert: `internal-observability` (the `owner` label).

| Alert | Severity | Runbook |
|---|---|---|
| SignalyardConsumerLagHigh | warning | [consumer-lag.md](consumer-lag.md) |
| SignalyardConsumerStalled | critical | [consumer-lag.md](consumer-lag.md) |
| SignalyardPipelineLatencyHigh | warning | [consumer-lag.md](consumer-lag.md) |
| SignalyardKafkaUnderReplicatedPartitions | critical | [under-replicated-partitions.md](under-replicated-partitions.md) |
| SignalyardKafkaBrokerMissing | warning | [under-replicated-partitions.md](under-replicated-partitions.md) |
| SignalyardIndexingErrors | warning | [indexing-errors.md](indexing-errors.md) |
| SignalyardDataDropped | critical | [data-dropped.md](data-dropped.md) |
| SignalyardUndecodableRecords | critical | [data-dropped.md](data-dropped.md) |
| SignalyardCollectorExportFailures | warning | [collector-export-failures.md](collector-export-failures.md) |

Commands assume the kind deployment (`kubectl -n signalyard`) and Prometheus at
`http://localhost:29090`. Label names are the ones in
[docs/conventions.md](../conventions.md).
