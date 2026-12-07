# Signalyard

Signalyard is a telemetry pipeline. Applications send OTLP to an edge OpenTelemetry Collector, which writes every request to Kafka. Go consumers read it back and store it:

- logs and spans are bulk-indexed into OpenSearch;
- metrics are remote-written to Prometheus.

A Go query API returns a service's correlated traces, logs and metric series in one response.

What it is built to show:

- **Durability.** Kafka runs RF 3 with `min.insync.replicas=2`, and the Collector produces with `acks=all` and idempotence. Consumers are at-least-once and commit only after storage acknowledges the write.
- **Idempotent writes.** Deterministic document IDs make a redelivered batch a no-op.
- **A harness that counts.** It counts every event end to end (loss, duplicates, emit-to-queryable latency) while a broker, a consumer, OpenSearch or the Collector is being broken.
- **Operability.** Lag and health metrics, alerts with runbooks and owners, and dashboards as code.

## Architecture

```mermaid
flowchart LR
  subgraph apps[Applications / loadgen]
    A[OTLP gRPC/HTTP]
  end
  A --> C[Edge Collector<br/>otelcol-contrib 0.166<br/>k8sattributes, queue with wait_for_result]
  C -- "otlp_proto, acks=all, idempotent, lz4" --> K
  subgraph K[Kafka 4.3 KRaft, 3 nodes, RF 3, min ISR 2]
    TL[otlp-logs<br/>6 partitions]
    TT[otlp-traces<br/>6 partitions]
    TM[otlp-metrics<br/>6 partitions]
  end
  TL --> CL[consumer-logs x2<br/>group signalyard-logs]
  TT --> CT[consumer-traces x2<br/>group signalyard-traces]
  TM --> CM[consumer-metrics x1<br/>group signalyard-metrics]
  CL -- "_bulk create, id = sha256(resource, record)" --> OS[(OpenSearch 3.10<br/>logs-YYYY.MM.DD)]
  CT -- "_bulk create, id = trace_id+span_id" --> OS2[(OpenSearch 3.10<br/>spans-YYYY.MM.DD)]
  CM -- "remote write v1, snappy" --> P[(Prometheus 3.16)]
  OS --> Q[Query API<br/>/v1/correlate, /v1/traces/id]
  OS2 --> Q
  P --> Q
  P --> G[Grafana dashboards]
  KE[kafka-exporter] --> P
```

The edge Collector does no batching of its own. The `batch` processor acknowledges the sender before Kafka has the data, so it is not used. Batching happens in the Kafka exporter's sending queue with `wait_for_result: true`, which means an OTLP request succeeds only after the brokers have acknowledged it.

Each Kafka record is one OTLP export request (`ExportLogsServiceRequest`, `ExportTraceServiceRequest` or `ExportMetricsServiceRequest`, protobuf).

The consumers (`cmd/consumer`) are franz-go group members with auto-commit off. Each one runs this loop:

1. poll a batch;
2. decode every record;
3. write the items to storage in chunks, in parallel, retrying only items that failed with 429 or 5xx;
4. commit the batch's offsets;
5. allow a rebalance.

A consumer that dies anywhere before step 4 has its batch redelivered to another member. Redelivered writes are no-ops:

| Signal | Store | Idempotency |
|---|---|---|
| spans | OpenSearch `spans-*` | `_id` = hex(trace_id) + hex(span_id). Bulk `create`, so a duplicate returns 409 and is counted, not written |
| logs | OpenSearch `logs-*` | `_id` = first 16 bytes of SHA-256 over the resource and the record's deterministic protobuf encoding |
| metrics | Prometheus | a sample is identified by (series, timestamp); a resent sample is ignored. `out_of_order_time_window` is 30m so redelivery after a crash is accepted |

Unsupported metric shapes are dropped and counted under `signalyard_consumer_items_dropped_total{reason}`:

- delta temporality, because Prometheus remote write is cumulative;
- exponential histograms;
- points flagged "no recorded value".

The details are in [docs/conventions.md](docs/conventions.md).

## Conventions

Resource attributes, Prometheus labels and the log format are shared with the Pagerlane and Rigforge projects, word for word. They are defined in [docs/conventions.md](docs/conventions.md).

| Resource attribute | Prometheus label |
|---|---|
| `service.name` | `service_name` |
| `deployment.environment` | `deployment_environment` |
| `k8s.namespace.name` | `k8s_namespace` |
| `k8s.pod.name` | `k8s_pod` |
| `k8s.container.name` | `k8s_container` |
| `app.stage` (custom) | `app_stage` |

Every component logs JSON lines with `timestamp`, `severity_text`, `body`, `service.name`, `trace_id` and `span_id`, as in [internal/logging](internal/logging). The same label names appear in:

- scrape relabelling ([deploy/k8s/prometheus/prometheus.yml](deploy/k8s/prometheus/prometheus.yml));
- remote-written series;
- alert rules;
- dashboards;
- query API responses.

## Query API

The OpenAPI spec is at [api/openapi.yaml](api/openapi.yaml) and is also served at `GET /openapi.yaml`. It is the contract that Pagerlane's `signalyard` adapter calls.

```bash
# Everything about one service in a window: traces (grouped spans), logs, metric series
curl -s 'http://localhost:28080/v1/correlate?service.name=checkout&start=2026-12-07T20:00:00Z&end=2026-12-07T20:15:00Z' | jq

# One trace, its logs, and metrics of every service it touched
curl -s http://localhost:28080/v1/traces/4bf92f3577b34da6a3ce929d0e0e4736 | jq
```

Responses use the convention names: `service.name` on traces and logs, and `service_name` and friends on series labels. If one backend fails, the API returns what the others returned plus a `warnings` entry. It returns `502` only when every backend fails.

## Running it

Requirements: Docker, Go 1.27, and for Kubernetes `kind` and `kubectl`.

### Docker Compose

```bash
make up      # 3 KRaft brokers, Collector, OpenSearch, Prometheus, Grafana, consumers, query API
make smoke   # 2,000 events/s for 20 s, then exact loss/duplicate verification
make down
```

Ports: OTLP `localhost:14317` (gRPC) and `14318` (HTTP), OpenSearch `19200`, Prometheus `19090`, Grafana `13000`, query API `18080`. Each can be overridden with the matching `SY_*_PORT` variable.

### kind (Kubernetes)

```bash
make kind-up       # kind cluster "signalyard" + Strimzi 1.3.1 operator
make kind-deploy   # build signalyard:dev, load it, apply deploy/k8s (Kustomize), wait for Ready
make kind-down
```

Kafka runs through Strimzi as three KRaft nodes, each both controller and broker (`KafkaNodePool` `dual`), with topics declared as `KafkaTopic` resources.

Ports: OTLP `localhost:24317`, OpenSearch `29200`, Prometheus `29090`, Grafana `23000`, query API `28080`.

## Load and chaos harness

The generator is `cmd/loadgen`. It sends a configurable mix of OTLP logs, spans and metric points through the Collector, at a fixed rate, over several gRPC connections. Every event carries `loadgen.run_id`, a per-signal `loadgen.seq` and its emit timestamp.

- **Latency.** Every Nth event per signal is a probe, giving 100 probes/s/signal by default. A poller queries OpenSearch (logs, spans) and Prometheus (metrics) every 50 ms until each probe is visible. The latency is emit-to-queryable, so for OpenSearch it includes the 1 s index refresh. Its resolution is 50 ms plus one query round trip.
- **Loss and duplicates.** Counted exactly, not sampled. After the load, the harness waits for storage to stop changing, then scans every sequence number in windows of 5,000:
  - a sequence that was acknowledged but never stored is *missing*;
  - one stored more than once is a *duplicate*.
- **Timeouts.** A probe that is not visible after 3 minutes stays in the percentiles at 3 minutes and the result is marked censored. It is never dropped.

```bash
make harness SCENARIO=baseline RATE=5000 DURATION=120
make harness SCENARIO=kill-broker RATE=5000 DURATION=120
make campaign        # rate steps, then every chaos scenario
make results-table   # Markdown table from results/runs/*
```

Each run writes `results/runs/<time>-<scenario>-<rate>/`, containing:

- `report.json`;
- `probes.csv` (every probe);
- `timeline.log` (load and fault timestamps);
- `hardware.txt`;
- pod restarts before and after the run.

The fault fires a third of the way into the load. The chaos scripts in [scripts/chaos](scripts/chaos) also work on their own:

| Scenario | What it does |
|---|---|
| `kill-broker` | `kubectl delete pod signalyard-dual-1 --grace-period=0 --force` (that node is both broker and controller), then waits until Strimzi brings it back Ready |
| `kill-consumer` | Polls the consumer's `signalyard_consumer_batch_in_flight` gauge until a batch is being written, then kills the pod with no grace period. That batch's offsets are never committed |
| `slow-opensearch` | Adds a toxiproxy latency toxic (500 ms ± 100 ms by default) between the consumers and OpenSearch for a third of the run. `--clear` removes it |
| `restart-collector` | `kubectl rollout restart deploy/otelcol` |

<!-- RESULTS -->

## Operability

- **Metrics.**
  - Consumers export `signalyard_consumer_*` series:
    - batch size in records and items;
    - write duration;
    - event-to-storage-ack latency;
    - items written, duplicates, dropped by reason, retries;
    - decode, commit and fetch errors;
    - per-partition lag;
    - a batch-in-flight gauge.
  - kafka-exporter (deployed by Strimzi) provides consumer-group lag and under-replicated partitions.
  - The Collector's own telemetry is scraped (`otelcol_*`).
  - The query API exports request durations.
- **Alerts.** [deploy/alerts/signalyard-alerts.yaml](deploy/alerts/signalyard-alerts.yaml) covers consumer lag, a stalled consumer, under-replicated partitions, a missing broker, indexing errors, dropped data, undecodable records, pipeline latency and Collector export failures.
  - Every rule carries `owner: internal-observability` and a `runbook_url` pointing into [docs/runbooks](docs/runbooks).
  - The rules have promtool unit tests in [deploy/alerts/tests.yaml](deploy/alerts/tests.yaml), run by `make rules-test`.
- **Dashboards as code.** [tools/dashgen](tools/dashgen) generates [deploy/dashboards](deploy/dashboards), and CI fails if the committed JSON is stale. There are three dashboards:
  - *Pipeline overview*;
  - *Kafka health*;
  - *Per-signal latency*.

<!-- SCREENSHOTS -->

## Tests

```bash
make test               # unit tests: decoding, dedupe IDs, sinks, consumer processors, query API, loadgen
make test-integration   # testcontainers: Kafka + OpenSearch + Prometheus
```

The integration tests write through the real consumer runtime:

1. Consumer A writes part of a batch, then hangs and is cancelled before committing, as if it crashed.
2. Consumer B in the same group gets the batch redelivered.
3. The test asserts that every event is stored exactly once, and that B's rewrites of A's partial batch were rejected as duplicates.

One test does this for logs in OpenSearch and one for metrics in Prometheus.

CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs:

- gofmt, vet, and unit tests with `-race`;
- the integration tests;
- promtool rule tests;
- Collector config validation;
- the dashboard up-to-date check;
- `kustomize build`;
- `docker compose config`.

## Layout

```
cmd/        consumer, queryapi, loadgen
internal/   conventions, logging, decode, docid, sink/{opensearch,promrw}, consumer, query, loadgen
api/        OpenAPI spec
deploy/     compose/, kind/, k8s/ (Kustomize), alerts/, dashboards/
scripts/    chaos/, harness/
tools/      dashgen, resultstable
docs/       conventions, runbooks, results
test/       integration (testcontainers)
```
