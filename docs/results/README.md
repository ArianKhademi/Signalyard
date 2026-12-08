# Results

Every number here comes from a run of `scripts/harness/run.sh` on the hardware below. Nothing is estimated. Each run directory contains:

- `report.json` (the loadgen report);
- `timeline.log` (load and fault timestamps);
- `node.csv` (node pressure every 5 s);
- `hardware.txt`;
- `pod-terminations.txt`;
- `probes.csv.gz` (every latency probe).

Regenerate a table with:

```bash
go run ./tools/resultstable docs/results/runs/*
```

## Hardware

| | |
|---|---|
| Host | Mac16,10, Apple M4 (4 performance + 6 efficiency cores), 24 GiB, macOS 26.6.2 |
| Docker VM | Docker Desktop, engine 29.10.1, **10 vCPU, 7.75 GiB RAM**, 1 GiB swap, one virtual disk shared by everything |
| Kubernetes | kind v0.33.0, **one node**, Kubernetes v1.37.0 |

Everything ran inside that single VM:

- Kafka 4.3.2 (Strimzi 1.3.1): 3 KRaft nodes, each controller + broker, 256m heap.
- OpenSearch 3.10.1: 1 node, 768m heap, 2.5 GiB limit.
- Prometheus v3.16.0.
- Collector contrib 0.166.0.
- Consumers: 2 for logs, 2 for traces, 1 for metrics.
- Query API.

The load generator ran on the macOS host and sent OTLP/gRPC through kind's port mapping, `localhost:24317`.

For the main campaign, the Docker VM also ran 9 idle containers from other projects (4% CPU, 135 MiB together).

## Method

- **Load.** Each run sends a fixed rate for 120 s, mixed 40% logs, 40% spans, 20% metric points, in OTLP requests of 500 events over 4 gRPC connections. Every run starts from empty `logs-*` and `spans-*` indices.
- **Acked ev/s.** Events whose OTLP export returned success divided by the load duration. Success means Kafka had the data with `acks=all`.
- **Latency.** Measured from emit to queryable. 100 probes per second per signal are polled every 50 ms in OpenSearch or Prometheus until visible. OpenSearch refreshes every 1 s, which sets most of the p50.
- **Missing and duplicates.** After the load, every acknowledged sequence number is checked in storage, not sampled:
  - acknowledged but not stored counts as *missing*;
  - stored more than once counts as a *duplicate*.
- **Timeouts.** A probe not visible within 3 minutes counts at 3 minutes and is marked `≥`.
- **Chaos.** The fault fires 40 s into the 120 s load.

## Main campaign (2026-12-07 23:00–23:58 UTC)

Raw data is in [runs/](runs).

### Throughput and latency

| Target ev/s | Acked ev/s (run 1, run 2) | Events per run | p50 ms | p95 ms | p99 ms | Missing | Duplicates |
|---:|---|---:|---|---|---|---:|---:|
| 5,000 | 4,999 · 5,000 | 600,000 | 707 · 707 | 1,206 · 1,210 | **1,711 · 1,710** | 0 | 0 |
| 10,000 | 9,995 · 9,995 | 1,200,000 | 705 · 707 | 1,256 · 1,312 | **1,709 · 2,055** | 0 | 0 |
| 20,000 | 19,987 · 19,986 | 2,400,000 | 731 · 730 | 1,308 · 1,359 | **1,608 · 1,813** | 0 | 0 |
| 30,000 | 29,975 · 29,994 | 3,600,500 | 775 · 744 | 1,393 · 1,272 | **1,763 · 1,673** | 0 | 0 |
| 40,000 | 39,970 · 39,974 | 4,800,000 · 4,800,500 | 797 · 788 | 1,497 · 1,512 | **1,870 · 1,949** | 0 | 0 |
| 50,000 | 49,972 · 49,981 | 6,000,500 · 6,000,000 | 875 · 998 | 1,732 · 2,768 | **2,177 · 3,754** | 0 | 0 |

Latency is for the worst of the three signals, which is always logs or spans; metrics p99 stayed between 166 and 352 ms. Storage caught up within 1 s of the load ending in every run.

Against the targets:

- **50,000 ev/s sustained: met.** Two 120 s runs accepted 6.0 million events each, at 49,972 and 49,981 ev/s, with none missing and none stored twice.
- **p99 under 2 s: met up to 40,000 ev/s, missed at 50,000 ev/s.**
  - From 5k to 40k, 9 of 10 runs had p99 between 1.6 and 1.95 s. One 10k run reached 2,055 ms.
  - At 50,000 ev/s, p99 was 2,177 ms and 3,754 ms.
- **Zero loss through broker restarts: met.** See the chaos table below.

### Chaos

| Scenario | Rate | Fault | Acked ev/s | p50 / p95 / p99 ms | Missing | Duplicates stored |
|---|---:|---|---:|---|---:|---:|
| kill-broker | 20,000 | `signalyard-dual-1` force-deleted at 23:35:36; Ready again 21.5 s later | 19,986 | 783 / 1,683 / 2,345 | 0 | 0 |
| kill-consumer | 20,000 | logs consumer SIGKILLed 10 ms after its batch-in-flight gauge read 1; ~1,084 duplicates rejected on redelivery, so part of the batch had reached OpenSearch before the kill | 19,987 | 808 / 4,840 / 9,040 | 0 | 0 |
| slow-opensearch | 20,000 | +500 ± 100 ms on every consumer→OpenSearch response for 40 s; bulk-write p50 went from 17 ms to ~480 ms | 19,986 | 955 / 2,032 / 2,350 | 0 | 0 |
| restart-collector | 20,000 | rolling restart; old pod gone and new one Ready after 13 s; 0 client retries | 19,991 | 733 / 1,383 / 1,959 | 0 | 0 |
| kill-broker | **50,000** | `signalyard-dual-1` force-deleted at 23:46:40; Ready again 32.6 s later | 48,624 | 11,670 / 34,424 / 45,532 | 0 | 0 |

Every chaos run, including a broker kill at 50,000 ev/s, ended with zero missing and zero duplicate events.

- **Kill-consumer.** Latency rises because the dead member's partitions wait out the 10 s Kafka session timeout before they are reassigned.
- **Kill-broker at 50k.** Throughput dipped while partitions moved their leaders. Storage was 29 s behind when the load ended and caught up without loss.

### Where the time goes at 50,000 ev/s

During a separate profiled 50k run (`20261207T234932Z-baseline-50000-profiled`; its 12 s p99 includes the profilers' own overhead) the following were captured in [profiles/baseline-50000](profiles/baseline-50000):

- 30 s CPU profiles of one consumer per signal and of the Collector;
- OpenSearch hot threads;
- per-container CPU;
- node pressure.

Per-container CPU, one sample from `top.txt`:

| Container | CPU |
|---|---:|
| OpenSearch | **533%** (5.3 of 10 cores) |
| Prometheus | 56% |
| 3 Kafka brokers | 45%, 19%, 10% |
| Collector | 24% |
| 5 consumers | 10–16% each |

- **Node CPU pressure.** In `node.csv`, the peak `cpu some` (10 s average) was 10% at 40k ev/s. At 50k it was 30% and 43%. Tasks were waiting for CPU.
- **OpenSearch hot threads.** The `write` pool threads were inside Lucene indexing (`IndexShard.applyIndexOperation` → `DocumentsWriterPerThread.updateDocuments`). Their stored-field compression (`DeflateWithPresetDictCompressor`) is the `best_compression` codec.
- **Consumers.** In the profiles, they spend their time in protobuf decoding and JSON encoding, using a small share of one core. They are not the bottleneck.

**Bottleneck.** Single-node OpenSearch indexing CPU, on a 10-vCPU VM that also runs Kafka, Prometheus and Kubernetes. At 50,000 ev/s OpenSearch indexes 40,000 documents/s, with one primary shard for logs and one for spans. CPU contention then pushes bulk write latency, and with it p99, past 2 s. A production deployment would scale this horizontally: OpenSearch data nodes and primary shards, with consumers scaled to match. None of that was tested here.

**Tested and rejected: the default (LZ4) codec instead of `best_compression`.** Two 50k runs with only the codec changed (`*-codec-default`) gave:

| Signal | best_compression p99 | LZ4 p99 |
|---|---|---|
| logs | 2,058 · 3,754 ms | 1,906 · 1,904 ms |
| spans | 2,177 · 2,866 ms | 5,192 · 4,897 ms |

Neither codec was better overall, so `best_compression` stays.

## Earlier runs on a degraded VM (21:02–22:37 UTC)

Raw data is in [runs-pre-restart/](runs-pre-restart). These runs came first, on the same hardware, with two differences:

- The Docker VM had been up for hours. Its 1 GiB swap was full and it was swapping continuously, even when idle.
- 27 containers from other projects were also running (32% CPU, 769 MiB). One of those projects was running its own load tests until about 21:13, overlapping the first runs here.

The pipeline lost nothing there either. Every run that verified had zero missing events and zero duplicates. Latency, however, was dominated by the machine:

- 5k and 10k ev/s runs had p99 anywhere from 2.7 s to 71 s.
- 20k ev/s and above overloaded the node:
  - the VM's OOM killer fired during both 20k runs, and the Collector and a logs consumer restarted in each. The termination reasons were lost in the later VM restart, so which process was killed is not recorded;
  - one 20k run had 29,500 events refused after 2 minutes of client retries;
  - 30k and 50k runs could not get more than 5,400–11,200 ev/s into Kafka.

At 22:37:32 Docker Desktop installed an update and restarted its VM (engine 29.9.3 → 29.10.1). That reboot ended the degraded state, and the main campaign ran on the restarted VM. The 30k run in progress at the time is marked `not verified`: the storage scan failed when OpenSearch went down, so its loss count is unknown. Three things changed at once: the VM restarted, the Docker engine changed, and the other project's containers did not come back. Their effects cannot be separated.

### Diagnosing the degraded VM

During a 10,000 ev/s run, per-container disk reads from cgroup `io.stat` ([evidence/node-io-10000.txt](evidence/node-io-10000.txt)) were:

| Container | Read MiB/s |
|---|---:|
| all pods | 447 |
| Collector | 125 |
| kube-apiserver | 62 |
| Prometheus | 60 |
| OpenSearch | 35 |

The Collector and API server have no data to read at that rate. They were faulting their own evicted program pages back in.

OpenSearch at its original 1.5 GiB limit had 30 MiB of page cache and 3.4 million refaults ([evidence/opensearch-page-cache-before.txt](evidence/opensearch-page-cache-before.txt)). The limit was raised to 2.5 GiB, and Kafka's heap was cut from 384m to 256m.

**Correction.** An earlier note attributed ~770 GB of reads to OpenSearch. That figure came from OpenSearch's `fs.io_stats`, which counts the whole shared disk, so it was wrong. The per-container numbers above replace it.

### Experiment: time-prefixed document IDs (rejected)

During the degraded runs, OpenSearch's write threads were inside the `_id` lookup that every `create` performs, reading terms blocks from disk ([evidence/opensearch-hot-threads-10000.txt](evidence/opensearch-hot-threads-10000.txt)):

```
InternalEngine.resolveDocVersion → PerThreadIDVersionAndSeqNoLookup.lookupVersion → SegmentTermsEnum.seekExact → loadBlock
```

Prefixing IDs with the event time should let lookups skip older segments. Two builds that differed only in ID format each ran 10k ev/s for 120 s from empty indices, in the order A, B, B, A:

| Run | IDs | logs p99 ms | traces p99 ms |
|---|---|---:|---:|
| `…212804Z-baseline-10000-idsA` | random | 2,672 | 2,667 |
| `…213102Z-baseline-10000-idsB` | time-prefixed | 17,717 | 17,922 |
| `…213404Z-baseline-10000-idsB` | time-prefixed | 7,125 | 7,166 |
| `…213710Z-baseline-10000-idsA` | random | 19,364 | 17,100 |

On that VM the same build varied 7× between runs, so ID format was not the limit, and the change was reverted. It was not re-tested on the restarted VM.

## Chaos runs with the first version of the scripts

Raw data is in [runs-post-restart-oldscripts/](runs-post-restart-oldscripts). These ran at 5,000 ev/s on the restarted VM, before two script bugs were fixed:

- **kill-consumer** read the in-flight gauge and deleted the pod through the API server, which takes longer than a batch. The kill landed between batches, and no duplicates were rejected afterwards, so it did not test redelivery. The script now watches the gauge and sends SIGKILL from the node itself.
- **restart-collector** logged "recovered" before the controller had seen the restart.

The loss results still stand: all of these runs had zero missing and zero duplicates. One difference from the clean campaign: the 5k restart-collector run saw 84 client retries and a p99 of 18.3 s, against 0 retries and 1.96 s at 20k in the main campaign.

## What this does not show

- **Production scale.** It is one Kubernetes node on one laptop VM. The three Kafka brokers share one disk and one kernel, so RF 3 protects against a broker process dying, not against a disk or machine failing. OpenSearch is a single node with no replicas.
- **Measurement independence.** The load generator ran on the same physical machine, outside the VM but sharing its CPU and memory bus.
- **Statistical confidence.** Each configuration ran twice, not enough for confidence intervals. The degraded-VM runs show how much the environment alone can move p99.
- **Exact latency.** Latency has 50 ms polling resolution plus one query round trip, and includes the 1 s OpenSearch refresh.
- **Longer runs.** Each run is 120 s; longer soak tests were not run.
