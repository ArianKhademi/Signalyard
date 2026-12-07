# Telemetry conventions

These conventions are shared, word for word, by Pagerlane, Signalyard and Rigforge.
Do not introduce another name for any concept listed here, in code, dashboards,
alerts, index mappings or docs.

## Resource attributes (OpenTelemetry semantic conventions)

| Attribute                | Meaning                                         | Example                 |
|--------------------------|-------------------------------------------------|-------------------------|
| `service.name`           | Logical service emitting the telemetry          | `signalyard-consumer`   |
| `service.version`        | Version of that service (git tag or SHA)        | `0.1.0`                 |
| `deployment.environment` | Environment the service runs in                 | `local`, `kind`, `prod` |
| `k8s.namespace.name`     | Kubernetes namespace of the emitting pod        | `signalyard`            |
| `k8s.pod.name`           | Kubernetes pod name                             | `consumer-logs-7d9f…`   |
| `k8s.container.name`     | Container name inside the pod                   | `consumer`              |
| `app.stage`              | Custom: pipeline stage of the emitting component | `edge-collector`       |

`app.stage` values used by Signalyard's own components:

| Value            | Component                                       |
|------------------|-------------------------------------------------|
| `loadgen`        | Load generator (`cmd/loadgen`)                  |
| `edge-collector` | OpenTelemetry Collector receiving OTLP          |
| `kafka`          | Kafka brokers and the Kafka exporter            |
| `consumer`       | Go consumers writing to OpenSearch / Prometheus |
| `storage`        | OpenSearch and Prometheus                       |
| `query-api`      | Correlation query API (`cmd/queryapi`)          |

## Prometheus labels

Prometheus label names map 1:1 from the resource attributes. These are the only
label names used for these concepts anywhere (scrape relabelling, remote-written
series, alert rules, dashboards, query API responses).

| Resource attribute       | Prometheus label         |
|--------------------------|--------------------------|
| `service.name`           | `service_name`           |
| `service.version`        | `service_version`        |
| `deployment.environment` | `deployment_environment` |
| `k8s.namespace.name`     | `k8s_namespace`          |
| `k8s.pod.name`           | `k8s_pod`                |
| `k8s.container.name`     | `k8s_container`          |
| `app.stage`              | `app_stage`              |

Rules:

- Scrape configs relabel Kubernetes service-discovery metadata onto these names
  (`__meta_kubernetes_namespace` → `k8s_namespace`, `__meta_kubernetes_pod_name`
  → `k8s_pod`, `__meta_kubernetes_pod_container_name` → `k8s_container`). The
  default `namespace`, `pod` and `container` labels are never kept.
- OTLP metrics remote-written by the Signalyard metrics consumer get these labels
  from the resource attributes above. Other resource attributes are not turned
  into labels.
- Data point attributes become labels with `.` and any other character outside
  `[a-zA-Z0-9_]` replaced by `_` (`http.route` → `http_route`).
- `alertname`, `severity` and `owner` are the alerting labels. `owner` names the
  team that is paged and is required on every alert rule.

## Logs

Every component writes one JSON object per line to stdout:

```json
{
  "timestamp": "2026-12-07T15:04:05.123456789Z",
  "severity_text": "INFO",
  "body": "flushed batch",
  "service.name": "signalyard-consumer",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "00f067aa0ba902b7",
  "...": "other attributes, flat, dotted keys"
}
```

- `trace_id`, `span_id`, `severity_text`, `service.name` and `body` are always
  present. `trace_id` and `span_id` are lowercase hex, empty strings when there is
  no active span.
- `severity_text` is one of `DEBUG`, `INFO`, `WARN`, `ERROR`.
- Extra attributes use OpenTelemetry-style dotted keys (`kafka.topic`,
  `kafka.partition`).

## Storage schema (OpenSearch)

Logs (`logs-YYYY.MM.DD`) and spans (`spans-YYYY.MM.DD`) documents promote the
resource attributes above to top-level fields with the same dotted names
(`service.name`, `k8s.pod.name`, …), mapped as `keyword`. The full resource and
attribute maps are kept in `resource` and `attributes` (`flat_object`). Log
documents also carry top-level `trace_id`, `span_id`, `severity_text` and `body`,
the same field names as the JSON log format.

The daily index is chosen from the event's own timestamp, never from the time it
was indexed, so a redelivered record always lands in the same index.

## Document IDs (deduplication)

| Signal  | `_id`                                                                  |
|---------|------------------------------------------------------------------------|
| Spans   | `trace_id` + `span_id` (hex, 48 chars)                                 |
| Logs    | First 16 bytes, hex, of SHA-256 over the resource, the scope name and version, and the deterministic protobuf encoding of the log record |
| Metrics | No ID: Prometheus stores one sample per (series, timestamp), so re-sending the same sample is a no-op |

Consumers index with the bulk `create` action. A `409` means the document is
already stored; it is counted as a duplicate and treated as success.
