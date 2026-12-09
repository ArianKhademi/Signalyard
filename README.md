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
make smoke   # 2,000 events/s for 30 s, then exact loss/duplicate verification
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

- **Latency.** Every Nth event per signal is a probe, giving 25 probes/s/signal by default. A poller queries OpenSearch (logs, spans) and Prometheus (metrics) every 100 ms until each probe is visible. The latency is emit-to-queryable, so for OpenSearch it includes the 1 s index refresh. Its resolution is 100 ms plus one query round trip. At these settings the probe searches cost OpenSearch 0.5–0.9% of its indexing time.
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
- pod restarts before and after the run, with termination reasons;
- `node.csv`, sampling node pressure, major faults and swap-ins every 5 s;
- per-pod CPU, OpenSearch indexing/merge/search counters and the consumers' environment;
- `opensearch-indices.csv`, the refresh, flush, merge, segment and translog counters of each `logs-*` and `spans-*` index every second;
- `host.csv` and `host-verdict.txt`: the Mac's own swap-ins and compressor activity every 5 s, and whether the run was **host-contaminated**. That means swap-ins averaging over 100 pages/s or reaching 1,000 pages/s in any 5 s interval, or compressions averaging over 10,000 pages/s. The compression limit catches a VM whose memory is churning through the compressor without being swapped. Such a run is moved to `results/runs-host-contaminated/`, rerun, and left out of `make results-table`. The VM's memory is the Mac's memory, so a swapping host slows everything in the VM without showing in any guest counter.

`TIMELINE=1` adds a broker-kill timeline:
- `kafkawatch` leader, ISR, group-state and per-partition lag events;
- Collector and consumer logs;
- Prometheus series at 1 s steps.

Read it with `go run ./tools/killtimeline <run dir>`.

`FRESH_INDICES=1` starts a run from empty indices (the campaign does this by default). Grafana is scaled to zero during runs; dashboards read Prometheus afterwards.

The fault fires a third of the way into the load. The chaos scripts in [scripts/chaos](scripts/chaos) also work on their own:

| Scenario | What it does |
|---|---|
| `kill-broker` | `kubectl delete pod signalyard-dual-1 --grace-period=0 --force` (that node is both broker and controller), then waits until Strimzi brings it back Ready |
| `kill-consumer` | On the node, polls a logs consumer's `signalyard_consumer_batch_in_flight` gauge. 10 ms after it reads 1, the script SIGKILLs the process: the batch is being written and its offsets are not committed. It then records how many duplicates the redelivery rejected |
| `slow-opensearch` | Adds a toxiproxy latency toxic (500 ms ± 100 ms by default) between the consumers and OpenSearch for a third of the run. `--clear` removes it. toxiproxy is only in the consumers' path for this scenario: `run.sh` routes the logs and traces consumers through it first ([toxiproxy-route.sh](scripts/chaos/toxiproxy-route.sh)) and back afterwards |
| `restart-collector` | `kubectl rollout restart deploy/otelcol`, then waits until the old pod is gone |

## Results

All numbers come from [docs/results](docs/results/README.md). That page has the per-run tables, the raw run folders, the profiles, the method and the runs that were set aside. The broker-kill write-up is in [docs/results/broker-kill-investigation.md](docs/results/broker-kill-investigation.md).

Setup for the current results (2026-12-08, 15:00–16:57 UTC):

- **Machine:** Apple M4 (4P+6E cores, **24 GiB**), with a Docker Desktop VM of **10 vCPU and 14 GiB**. No other VM was running, and the Mac's own memory was sampled every 5 s in every run. Not one of the 34 runs was host-contaminated (see below).
- **Cluster:** a one-node kind cluster running everything: 3 Kafka nodes (512m heap, 1 CPU request each), 1 OpenSearch node (2g heap, one shard per index, 0 replicas, 1 s refresh), the Collector and 5 consumers.
- **Durability:** `acks=all`, RF 3, `min.insync.replicas=2`, idempotent producer, synchronous translog.
- **Load:** the generator ran natively on the Mac. The mix was 40% logs, 40% spans and 20% metric points, at each rate for 120 s, **3 runs each**.

Generated with `go run ./tools/resultstable -summary docs/results/runs-20261208-clean/*`. Values are the median (min–max) of 3 runs. Latency is emit-to-queryable for the worst signal. Missing and duplicates are counted exactly, by sequence number, summed over the 3 runs.

| Runs | Scenario | Target ev/s | n | Acked ev/s median (min–max) | p50 ms | p95 ms | p99 ms | Missing | Duplicates | Probe timeouts | Drain s median (min–max) |
|---|---|---:|---:|---|---|---|---|---:|---:|---:|---|
| baseline-30000-clean | baseline | 30000 | 3 | 29990 (29982–29991) | 770 (769–771) | 1353 (1338–1355) | 1619 (1601–1703) | 0 | 0 | 0 | 1 (1–1) |
| baseline-40000-clean | baseline | 40000 | 3 | 39969 (39969–39973) | 793 (790–803) | 1377 (1332–1453) | 1652 (1628–1740) | 0 | 0 | 0 | 1 (0–1) |
| baseline-50000-clean | baseline | 50000 | 3 | 49961 (49960–49973) | 815 (815–815) | 1444 (1412–1464) | 1713 (1696–1745) | 0 | 0 | 0 | 0 (0–1) |
| kill-broker-20000-clean | kill-broker | 20000 | 3 | 19986 (19986–19987) | 753 (731–754) | 1303 (1278–1328) | 1653 (1604–1654) | 0 | 0 | 0 | 0 (0–0) |
| kill-broker-50000-clean | kill-broker | 50000 | 3 | 49964 (49961–49977) | 845 (815–864) | 1668 (1494–3098) | 2266 (1867–4668) | 0 | 0 | 0 | 1 (0–1) |
| kill-consumer-20000-clean | kill-consumer | 20000 | 3 | 19991 (19991–19991) | 803 (778–803) | 2006 (1579–4618) | 8910 (8255–9369) | 0 | 0 | 0 | 0 (0–1) |
| slow-opensearch-20000-clean | slow-opensearch | 20000 | 3 | 19986 (19986–19987) | 976 (929–977) | 1977 (1952–2004) | 2429 (2354–2478) | 0 | 0 | 0 | 1 (0–1) |
| restart-collector-20000-clean | restart-collector | 20000 | 3 | 19991 (19987–19995) | 729 (728–753) | 1333 (1228–1426) | 1953 (1529–1979) | 0 | 0 | 0 | 0 (0–1) |

Against the targets:

- **50,000 events/s sustained:** met. Each 120 s run accepted 6.0 million events.
- **p99 under 2 s:** met at every rate, including 50,000 ev/s, where all 3 runs were between 1.70 and 1.75 s. On the clean host the node used about 3.3 of its 10 cores at 50k, and the p99 is mostly the 1 s refresh plus batching.
- **Zero loss through faults:** met. There were 0 missing and 0 duplicates in all 34 runs, including broker kills at 20k and 50k, mid-batch consumer kills (about 1,000 duplicates rejected on redelivery each time), a slow OpenSearch and a Collector restart.

Follow-ups on 2026-12-09, on the same setup, with the host gate on ([details](docs/results/README.md#follow-ups-on-2026-12-09), raw data in [docs/results/runs-20261209-clean](docs/results/runs-20261209-clean)):

| Test | Result |
|---|---|
| Throughput ramp, 2 runs × 120 s per rate, stop at the first rate with acked < 99% of target, p99 > 5 s or any loss | 60,000 ev/s: all acked, 0 lost, p99 1.9 and 2.3 s. **75,000 ev/s: first failure**: all acked and 0 lost, but p99 2.2–5.3 s over 3 runs. The highest rate held with p99 under 2 s and zero loss is **50,000 ev/s**. |
| Bottleneck at 75,000 ev/s | OpenSearch, single node, one shard per index: 4.0–4.8 cores (2.4 at 50k), merge time up to 2.3× and refresh time up to 2.1× those at 50k, one merge thread at 47% of a core. The load generator used about 24% of one core. |
| Kafka session timeout 10 s → 6 s | kill-consumer p99 at 20k: **5.1 s** median (4.8–5.5) against 8.9 s (8.3–9.4). No rebalances in six 50k baselines, and alternating 10 s and 6 s runs showed no baseline cost. Now the default, deployed and verified: the group is back to Stable 6.8 s after a kill. |
| 50k re-runs, evening of 2026-12-09 | Throughput and zero loss held, but p99 ranged **1.8–5.4 s**: short spans-only visibility stalls inside OpenSearch (3–5 s of probes at 2–5 s), in 7 of 11 runs. The same stalls explain the slow LZ4 runs and part of the 75k ramp tail. |
| Stall investigation, per-index sampling | A stall is a refresh held up behind a merge of the index's young segments: no refresh for 4 s while a merge ran, then one 3.3 s refresh as segments went 9 → 2, with indexing steady throughout. It does not follow OpenSearch uptime (0 stalls in 6 runs at 1 min–6 h) or segment count. Why stalls were frequent for two hours and then rare is still open. |

What changed from the first published numbers, and why:

- **Broker kill at 50k: p99 45.5 s on 2026-12-07, 2.27 s median now.** The tail was a capacity collapse on a node with no CPU headroom. On 2026-12-08 the headroom was taken mainly by the Mac swapping the VM's memory. The durability-keeping fixes still help on a clean host (median p99 4.85 s before them, 2.27 s after), but the ranges overlap. See [the investigation](docs/results/broker-kill-investigation.md).
- **A bigger VM made things worse at first.** Raising the VM from 7.75 to 14 GiB over-committed the 24 GiB Mac while another VM and a desktop LLM process were running. The Mac swapped hard: 14,000 swap-ins/s during a run. 50k p99 then ranged from 2.3 s to 154 s with no config change. Freeing host memory, not changing the pipeline, gave the results above. Every run from that period is kept, marked confounded, in [docs/results/runs-20261208-host-pressure](docs/results/runs-20261208-host-pressure). Since then, every run samples the Mac's swap and is set aside and rerun if the host was swapping.
- **Codec.** LZ4 was briefly made the default on confounded data. A clean paired test at 40k reverted it: best_compression won 3 of 3 pairs, with a p99 median of 1,714 ms against 5,228 ms for LZ4. LZ4 used less CPU and more disk.

### What a reviewer should poke at

- **One node, one laptop.** It is one Kubernetes node in one VM on a 24 GiB Mac. The three Kafka brokers share one disk and kernel, so RF 3 and `min.insync.replicas=2` are exercised against a broker process dying, not a machine or disk failing. OpenSearch is one node with no replicas.
- **The hardware ceiling is the Mac's RAM.** The pipeline's VM, any other VM and the desktop apps share 24 GiB. When they don't fit, macOS swaps the VM and latency goes from under 2 s to minutes with no change to the pipeline. That happened on 2026-12-08 and is documented. On 2026-12-09, after the other workloads had stopped, the VM's memory was still sitting in the compressor; one run passed the swap-in limits and still had a 19 s p99. The gate now checks compressor churn too. It detects these cases and reruns; it doesn't prevent them.
- **50k latency is not stable from day to day.** The same 50k baseline gave p99 1.60–1.75 s on 2026-12-08 and 1.8–5.4 s on 2026-12-09, from spans stalls inside OpenSearch: refreshes held up behind merges of young segments. Why they come and go is still open ([details](docs/results/README.md#open-intermittent-spans-visibility-stalls-at-50000-evs)).
- **Throughput ceiling is a single OpenSearch node.** At 75k, p99 crossed 5 s in one of three runs while OpenSearch merges and refreshes fell behind. Nothing was lost, and the rest of the pipeline stayed light. Refresh interval, merge policy, more shards and more data nodes were not tested.
- **Shared machine.** The load generator shares the physical machine. Three runs per configuration is not enough for confidence intervals, and the broker-kill before/after ranges overlap.
- **Latency resolution.** Latency has 100 ms resolution plus one query round trip. Its floor is set by the 1 s OpenSearch refresh.
- **Earlier runs kept, not hidden.** The degraded-VM runs, the 2026-12-07 campaign and the host-pressure runs are all in `docs/results`, each labelled with why it is superseded.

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

![Pipeline overview during the campaign](docs/img/pipeline-overview.png)

*Pipeline overview, 23:00–23:58 UTC: the rate steps from 5k to 50k ev/s, then the chaos runs. The duplicate spike at 23:38 is the kill-consumer redelivery.*

![Kafka health](docs/img/kafka-health.png)

*Kafka health: the broker count dips and 6 under-replicated partitions show up during the two broker kills (23:35, 23:46).*

![Per-signal latency](docs/img/signal-latency.png)

*Per-signal latency, by stage (Collector → Kafka, storage write, batch size). The peak at 23:47 is the broker kill at 50,000 ev/s.*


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
cmd/        consumer, queryapi, loadgen, kafkawatch (broker-kill timelines)
internal/   conventions, logging, decode, docid, sink/{opensearch,promrw}, consumer, query, loadgen
api/        OpenAPI spec
deploy/     compose/, kind/, k8s/ (Kustomize), alerts/, dashboards/
scripts/    chaos/, harness/
tools/      dashgen, resultstable, killtimeline, podcpu
docs/       conventions, runbooks, results
test/       integration (testcontainers)
```
