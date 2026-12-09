# Results

Every number here comes from a run of `scripts/harness/run.sh` on the hardware below. Nothing is estimated. Each run directory contains:

- `report.json`, the loadgen report;
- `timeline.log`, with load and fault timestamps;
- `hardware.txt`;
- `pod-terminations.txt`;
- `probes.csv.gz`, every latency probe;
- `node.csv`, node pressure every 5 s;
- `pods-cpu.csv.gz`, per-pod CPU every 5 s;
- `opensearch.csv.gz`, write pool, indexing, merge, refresh, GC and search counters every 1 s (and the JVM's uptime since 2026-12-09 22:47 UTC);
- `consumer-env.txt`;
- `loadgen-host.csv`.

Since 2026-12-08 15:00 UTC, runs also record:

- `host.csv`, the Mac's swap-ins, compressor activity and free memory every 5 s;
- `host-verdict.txt`;
- `indices.txt`.

Since 2026-12-09 22:47 UTC, runs also record `opensearch-indices.csv.gz`, the per-index refresh, flush, merge, segment and translog counters every 1 s.

Broker-kill runs with `TIMELINE=1` add `kafkawatch.jsonl.gz`, Collector and consumer logs, and `prom/`.

Regenerate a table with:

```bash
go run ./tools/resultstable docs/results/runs-20261208-clean/*            # one row per run
go run ./tools/resultstable -summary docs/results/runs-20261208-clean/*   # median (min–max) per scenario
go run ./tools/resultstable -summary docs/results/runs-20261209-clean/*   # 2026-12-09 ramp and session timeout
go run ./tools/killtimeline docs/results/runs-20261208-clean/<a kill-broker run>
go run ./tools/podcpu docs/results/runs-20261208-clean/<run>
```

`resultstable` leaves out any run marked host-contaminated (see [Host-health gate](#host-health-gate)).

## Hardware and settings

| | |
|---|---|
| Host | Mac16,10, Apple M4 (4 performance + 6 efficiency cores), **24 GiB**, macOS 26.6.2 |
| Docker VM | Docker Desktop, engine 29.10.1, 10 vCPU, 1 GiB swap, one virtual disk shared by everything |
| Kubernetes | kind v0.33.0, **one node**, Kubernetes v1.37.0 |
| Images | Kafka 4.3.2 (Strimzi 1.3.1), OpenSearch 3.10.1, Prometheus v3.16.0, Collector contrib 0.166.0, toxiproxy 2.13.0 |

The load generator runs natively on the Mac and sends OTLP/gRPC through kind's port mapping, `localhost:24317`.

What changed between the 2026-12-07 campaign and the 2026-12-08 clean-host campaign:

| Setting | 2026-12-07 | 2026-12-08 clean host |
|---|---|---|
| Docker VM memory | 7.75 GiB | **14 GiB** (13.63 GiB visible) |
| Other memory users on the Mac | a 4 GiB Lima VM and a desktop LLM process (about 5 GB) were running; host memory not recorded | both stopped; host memory recorded per run |
| OpenSearch heap / memory limit | 768m / 2.5 GiB | 2g / 5 GiB |
| Kafka heap / memory / CPU request, per broker | 256m / 768Mi / 250m | 512m / 1 GiB / 1 |
| Logs and traces consumers: memory limit, GOMEMLIMIT | 256Mi, 200MiB | 512Mi, 400MiB |
| Consumer prefetch | 8 MiB per partition, buffered fetches unbounded | 1 MiB per partition, 4 MiB per fetch, at most 2 buffered |
| Metrics consumer records per poll | 64 | 256 |
| Latency probes | 100/s per signal, polled every 50 ms | 25/s per signal, polled every 100 ms |
| toxiproxy | always between consumers and OpenSearch | only for slow-opensearch |
| Index codec | best_compression | best_compression (LZ4 tested and rejected, below) |

These stayed the same:

- **OpenSearch indices.** One shard, **0 replicas** (a single node cannot hold a replica), `refresh_interval` 1 s.
- **Kafka durability.** `acks=all`, RF 3, `min.insync.replicas=2`, idempotent producer.
- **OpenSearch durability.** Synchronous translog.

## Method

- **Load.** Each run sends a fixed rate for 120 s, mixed 40% logs, 40% spans, 20% metric points. Requests carry 500 events over 4 gRPC connections. Every run starts from empty `logs-*` and `spans-*` indices.
- **Acked ev/s.** Events whose OTLP export returned success, divided by the load duration. Success means Kafka had the data with `acks=all`.
- **Latency.** Measured from emit to queryable. Probes are polled in OpenSearch or Prometheus until visible.
  - The 1 s OpenSearch refresh sets most of the p50, and is the floor for logs and spans.
  - On the clean-host runs, probe searches took **0.5–0.9%** of OpenSearch's indexing time during the load, measured from `opensearch.csv`.
  - The probe rate was cut from 100/s to 25/s on 2026-12-08. The "about 20%" that motivated the cut was a cumulative counter since OpenSearch started. It included every run's post-load verification scans, so it was not a measurement of probe cost. The old settings' per-run cost was not measured.
- **Missing and duplicates.** After the load, every acknowledged sequence number is checked in storage, not sampled:
  - acknowledged but not stored counts as *missing*;
  - stored more than once counts as a *duplicate*.
- **Timeouts.** A probe not visible within 3 minutes counts at 3 minutes and is marked `≥`.
- **Chaos.** The fault fires 40 s into the 120 s load.
- **Repeats.** Each configuration runs 3 times. Tables show the median and the min–max.

### Host-health gate

The Docker VM's memory is ordinary macOS memory. When the Mac runs short, macOS compresses and swaps the VM's pages, and everything in the VM slows down. Nothing in the VM's own counters shows it (see [below](#host-memory-pressure-on-2026-12-08-morning)). So every run since 15:00 UTC on 2026-12-08 works as follows:

1. **Sampling.** The Mac's `vm_stat` swap-ins and compressor activity and its free-memory level are recorded every 5 s ([host-sample.sh](../../scripts/harness/host-sample.sh)).
2. **Verdict.** A run is **host-contaminated** if any of these hold ([host-verdict.sh](../../scripts/harness/host-verdict.sh)):
   - swap-ins average more than **100 pages/s** over the run (pages are 16 KiB, so 100/s is about 1.6 MiB/s);
   - swap-ins exceed **1,000 pages/s** in any 5 s interval;
   - compressions average more than **10,000 pages/s** over the run. This limit was added on 2026-12-09, after a run passed both swap-in limits while the VM's memory churned through the compressor (see [below](#host-conditions-and-a-gap-in-the-gate)).
3. **Handling.** A contaminated run is moved to `runs-host-contaminated/`, rerun up to 3 times and left out of the tables.

Before the clean-host campaign, a 60 s idle check with the cluster up gave a swap-in mean of 6/s, a peak of 29/s and 71% of memory free ([evidence](evidence/host-memory/idle-check)).

**No run in the clean-host campaign was host-contaminated.** Across the 34 runs the highest 5 s swap-in rate was 674/s (the first codec run), and the highest run mean was 35/s. Re-judged with the compression limit, all 34 still pass: the highest run mean was 7,040 compressions/s.

## Clean-host campaign (2026-12-08 15:00–16:57 UTC)

Raw data is in [runs-20261208-clean/](runs-20261208-clean).

### Throughput and latency

| Target ev/s | Acked ev/s median (min–max) | p50 ms | p95 ms | p99 ms median (min–max) | Missing | Duplicates | Drain s |
|---:|---|---|---|---|---:|---:|---|
| 30,000 | 29,990 (29,982–29,991) | 770 | 1,353 | **1,619** (1,601–1,703) | 0 | 0 | 1 |
| 40,000 | 39,969 (39,969–39,973) | 793 | 1,377 | **1,652** (1,628–1,740) | 0 | 0 | 1 |
| 50,000 | 49,961 (49,960–49,973) | 815 | 1,444 | **1,713** (1,696–1,745) | 0 | 0 | 0 |

These are 3 runs per rate, each 120 s, with 3.6, 4.8 and 6.0 million events per run. Latency is for the worst of the three signals, which is always logs or spans; metrics p99 stayed between 212 and 268 ms. Drain is how far storage was behind when the load ended.

Against the targets:

- **50,000 ev/s sustained: met.** Each run accepted 6.0 million events.
- **p99 under 2 s: met at every rate, including 50,000 ev/s.** All 9 runs were between 1.60 and 1.75 s.
- **Zero loss: met.** 0 missing and 0 duplicates in all 34 runs, including every chaos run.

### Index codec: best_compression vs LZ4

LZ4 had been made the default on data later found to be confounded by host memory pressure. So it was re-tested on the clean host at 40,000 ev/s, alternating the two codecs, 3 runs each. The decision rule was written down before the runs ([codec-decision-rule.txt](evidence/codec/codec-decision-rule.txt)): a codec wins if it has the lower p99 in at least 2 of the 3 pairs *and* the lower median. Otherwise the default reverts to best_compression.

| Pair | best_compression p99 | LZ4 p99 |
|---|---:|---:|
| 1 | **1,779 ms** | 5,228 ms |
| 2 | **1,654 ms** | 1,690 ms |
| 3 | **1,714 ms** | 5,351 ms |
| Median | **1,714 ms** | 5,228 ms |
| OpenSearch cores, per run | 2.08 · 2.02 · 1.73 | 1.71 · 1.48 · 1.30 |
| Index store after the run | 1,093 · 1,053 · 1,077 MB | 1,457 · 1,235 · 1,155 MB |

- **Decision.** best_compression won all three pairs, so it stays the default.
- **Trade-off.** LZ4 used less OpenSearch CPU and more disk.
- **Open question.** Its two slow runs were slow on spans (5.2 and 5.4 s). They are short spans visibility stalls, the same effect as on 2026-12-09 ([below](#open-intermittent-spans-visibility-stalls-at-50000-evs)), whose cause is still open. Whether LZ4 makes them more likely was not tested further.

### Chaos

| Scenario, 3 runs each | Rate | Fault | Acked ev/s median | p50 ms | p99 ms median (min–max) | Missing | Duplicates stored |
|---|---:|---|---:|---|---|---:|---:|
| kill-broker | 20,000 | `signalyard-dual-1` force-deleted; Ready again after 20.8–21.4 s | 19,986 | 753 | 1,653 (1,604–1,654) | 0 | 0 |
| kill-broker | **50,000** | same; Ready again after 20.9–21.4 s | 49,964 | 845 | **2,266** (1,867–4,668) | 0 | 0 |
| kill-consumer | 20,000 | logs consumer SIGKILLed mid-batch; 1,017 · 1,067 · 1,012 duplicates rejected on redelivery | 19,991 | 803 | 8,910 (8,255–9,369) | 0 | 0 |
| slow-opensearch | 20,000 | +500 ± 100 ms on every consumer→OpenSearch response for 40 s (via toxiproxy) | 19,986 | 976 | 2,429 (2,354–2,478) | 0 | 0 |
| restart-collector | 20,000 | rolling restart; new pod Ready 2.2–3.2 s after the rollout started; 136–181 client retries | 19,991 | 729 | 1,953 (1,529–1,979) | 0 | 0 |

- **Kill-consumer.** Latency rises because the dead member's partitions wait out the 10 s Kafka session timeout before they are reassigned. A 6 s timeout cut this to 5.1 s on 2026-12-09 and is now the default ([below](#kafka-session-timeout-10-s--6-s)).
- **Restart-collector.** The client retries are OTLP exports that hit the old pod while it shut down. All were accepted on retry.

### Broker kill at 50,000 ev/s

See [broker-kill-investigation.md](broker-kill-investigation.md): symptom, evidence, root cause, fix, measured result and what was ruled out. In short:

- The 45.5 s (2026-12-07) and 166 s (2026-12-08 morning) tails came from a node with no CPU headroom.
- On the morning of 2026-12-08, the headroom was taken mainly by the Mac swapping the VM's memory.
- On the clean host:
  - before the fixes: p99 median 4.85 s (4.01–4.87);
  - after the fixes: p99 median 2.27 s (1.87–4.67);
  - no OOM kills, no rebalances, and the broker Ready in about 21 s in both.

### Where the time goes at 50,000 ev/s

Per-pod CPU, averaged over the clean 50k runs (`pods-cpu.csv`):

| | Cores (of 10) |
|---|---:|
| Whole node | 3.2–3.3 |
| OpenSearch | 2.3–2.4 |
| Prometheus | 0.2 |
| Collector | 0.1 |
| Each consumer | about 0.06 |

- **Node CPU pressure.** `cpu some` avg10 stayed around 1%, so tasks were not waiting for CPU.
- **Profiled run.** One run ran with profilers attached (`20261208T154922Z-baseline-50000-clean-profiled`, p99 1,795 ms). Its captures are in [profiles/clean-baseline-50000](profiles/clean-baseline-50000):
  - 30 s CPU profiles of one consumer per signal and of the Collector, as `pprof -top` text;
  - OpenSearch hot threads;
  - node pressure.
- **Consumers.** They used 4.6–7.5% of one core each. The Collector used 11%.
- **OpenSearch hot threads.** The busiest thread was a Lucene merge (31% of a core). Write threads were at about 13% each.

**There is no CPU bottleneck at 50,000 ev/s on a clean host.** The p99 of about 1.7 s is mostly the 1 s refresh interval plus batching. A lower refresh interval would lower the floor at the cost of more segments and merges; that was not tested. Above 50,000 ev/s, OpenSearch merging and refresh become the limit (see [Throughput ceiling](#throughput-ceiling)).

## Follow-ups on 2026-12-09

Two follow-ups ran between 19:52 and 20:48 UTC, on the same cluster, settings and images as the clean-host campaign. They tested the throughput ceiling and a shorter Kafka session timeout. Controls and a redeploy followed at 21:41–22:20 UTC. Raw data is in [runs-20261209-clean/](runs-20261209-clean). The runs the host-health gate rejected are in [runs-20261209-host-contaminated/](runs-20261209-host-contaminated).

### Host conditions, and a gap in the gate

Before the first attempt (16:59 UTC), three things were found:

- **The kind node was stopped.** It had been killed at 06:55 UTC, while Docker restarted, and was started again.
- **Another kind cluster was resident.** It belonged to another project and took 2.7 GiB in the same Docker VM. It had been running since 06:29.
- **A desktop LLM process held 5.1 GB.**

The first 50k sanity run swapped in at a mean of 603 pages/s and was rejected. The other cluster and the LLM process were then stopped. Three more attempts at 17:18–17:29 showed the gate's gap:

| Attempt | Swap-ins/s mean (peak 5 s) | Compressions/s mean | Node `cpu some` | p99 |
|---|---|---:|---:|---:|
| 17:18 | 272 (5,428) | 31,151 | | 4.6 s |
| 17:22 | 109 (2,186) | 51,278 | 31.6% | 10.7 s |
| 17:25 | **54 (480)** | **42,910** | 28.1% | **19.0 s** |
| Clean runs of 2026-12-08 (34) | at most 35 | 0–7,040 (median 442) | 0.6–4.3% | |

The 17:25 run passed the swap-in limits but was 11× slower than a clean run. The VM's memory was still sitting in the Mac's compressor after the other workloads stopped. The compressor held 28.8 GiB of data in 11.7 GiB of RAM, and only about 70 MB was free. So every page the VM touched was decompressed and another was compressed. The Mac decompressed 41,667 pages/s, and OpenSearch needed 4.6 cores for the same 50k load (2.4 on a clean host).

**Gate change.** A run is now also host-contaminated if compressions average more than **10,000 pages/s** over the run ([host-verdict.sh](../../scripts/harness/host-verdict.sh)). All 34 clean runs of 2026-12-08 still pass, and all of today's slow runs are flagged.

More desktop apps were then closed. At the 19:52 UTC idle check, swap-ins were 0/s and compressions 2,864/s. Two more sanity attempts were rejected on compression alone, at 21,366/s and then 11,118/s, with p99 2.2 and 1.9 s and zero swap-ins. The third passed: p99 1,814 ms, compressions 5,574/s.

All 12 rejected runs from 2026-12-09 are in `runs-20261209-host-contaminated/`: 7 sanity attempts, the first attempts of the three 6 s baselines, and two 10 s control runs. Two runs were stopped by hand partway and are not kept. One was a sanity retry stopped while the host was swapping, the other stopped to give another project the Docker VM.

### Throughput ceiling

The stop rule was written down before the runs. Rates are tried in order (60k, 75k, 100k, 125k, 150k, 200k), 2 runs × 120 s each. A rate **fails** if either run:

- acks under 99% of the target;
- has a worst-signal p99 above 5 s;
- loses any event.

The ramp stops at the first failing rate, and that rate gets a third run with profilers attached. A rate **holds** if both runs have p99 under 2 s and zero loss.

| Target ev/s | Run | Acked ev/s | p99 ms (worst signal) | Missing / dups | Node cores (of 10) | OpenSearch cores | Node `cpu some` | Result |
|---:|---|---:|---:|---|---:|---:|---:|---|
| 50,000 | sanity | 49,965 | 1,814 | 0 / 0 | 3.45 | 2.42 | 2.3% | holds |
| 60,000 | 1 | 59,952 | 1,896 | 0 / 0 | 4.17 | 3.05 | 3.7% | |
| 60,000 | 2 | 59,957 | 2,302 | 0 / 0 | 4.57 | 3.34 | 6.3% | passes, but not under 2 s |
| 75,000 | 1 | 74,936 | **5,251** | 0 / 0 | 6.20 | 4.78 | 20.2% | **fails** (p99 > 5 s) |
| 75,000 | 2 | 74,943 | 3,182 | 0 / 0 | 5.68 | 4.29 | 14.2% | |
| 75,000 | profiled | 74,931 | 2,213 | 0 / 0 | 5.22 | 3.97 | 8.3% | |

What the ramp found:

- **Highest rate held with p99 under 2 s and zero loss: 50,000 ev/s.** That is the clean 2026-12-08 campaign (9 runs, 1.60–1.75 s) plus today's sanity run (1.81 s). Later on 2026-12-09, 50k runs ranged up to 5.4 s because of spans stalls (see [below](#open-intermittent-spans-visibility-stalls-at-50000-evs)). 60,000 ev/s took every event, with nothing lost, but one of its two runs had a p99 of 2.3 s.
- **First failing rate: 75,000 ev/s.** Throughput held (99.91–99.92% acked) and nothing was lost or duplicated. But p99 ranged from 2.2 to 5.3 s across the three runs, and one run went over the 5 s limit. Both slow runs had spans and logs visibility stalls, and the profiled run had none ([details](#open-intermittent-spans-visibility-stalls-at-50000-evs)), so the failure is not pure capacity. 100,000 ev/s and above were not run.
- **The load generator was not the limit.** It used a mean of 19–24% of one Mac core at every rate, with a peak of 41% in the 50k sanity run, and it acked within 0.1% of the target.

Where the time goes at 75,000 ev/s:

- **OpenSearch is the bottleneck.** Its CPU grows faster than the load: 2.4 cores at 50k, 3.0–3.3 at 60k, 4.0–4.8 at 75k (1.5× the load, 1.6–2.0× the CPU).
- **Merging and refresh grow fastest.** Against the 50k sanity run, per 120 s run:
  - merge time grew from 128 s to 207–295 s;
  - refresh time grew from 25 s to 38–54 s;
  - young GC time grew from 1.5 s to 3.2–4.5 s.
- **Refreshes fell behind.** Fewer completed (229 at 50k, 207–225 at 75k), so some took longer than the 1 s interval. The run with p99 over 5 s had the most merge and refresh time.
- **No rejections.** The write queue peaked at 4, with no rejections.
- **Hot threads** in the profiled run ([profiles/ramp-baseline-75000](profiles/ramp-baseline-75000)): one Lucene merge thread on the logs index took 47% of a core, against 31% at 50k. Write threads took 20–28% each.
- **Everything else stayed light.** The Collector used 22% of a core and each consumer 9–18%. Each index is one shard on one node, so merges for an index cannot be spread across nodes.
- **The node was not out of cores.** It reached 5.2–6.2 of 10 cores, but tasks waited for CPU 8–20% of the time (2–6% at 50–60k). Most cores were not saturated; the wait was more likely the busy OpenSearch threads competing with each other, with Kafka and with the host. Tuning was not attempted: refresh interval, merge policy, more shards, more nodes.

### Kafka session timeout: 10 s → 6 s

The kill-consumer p99 of about 8.9 s was set by the 10 s session timeout: the killed member's partitions are not reassigned until the group gives up on it. The consumers were set to `SESSION_TIMEOUT=6s`, the brokers' `group.min.session.timeout.ms`, with `HEARTBEAT_INTERVAL=1s` (unchanged, a sixth of the timeout). That was applied with `kubectl set env` for these runs only. The rule, set in advance: keep it only if kill-consumer p99 drops and the 50k baselines show no spurious rebalances.

| | Session 10 s (2026-12-08) | Session 6 s (2026-12-09) |
|---|---|---|
| kill-consumer 20k, p99 median (min–max) | 8,910 ms (8,255–9,369) | **5,134 ms** (4,757–5,457) |
| Duplicates rejected on redelivery | ~1,017 · 1,067 · 1,012 | ~1,029 · 1,041 · 1,080 |
| Missing / duplicates stored | 0 / 0 | 0 / 0 |
| Kill to group back to Stable with 2 members | | 6.6 s (run 1) |
| Group state changes in 50k baselines | not recorded | **0** in 6 runs |

What the 6 s runs showed:

- **No spurious rebalances.** `kafkawatch` polled the groups every 250 ms in all six 50k baselines: the three clean ones and the three the host gate rejected, which ran under heavy host compression. The groups never left Stable, and the consumers logged no partition assignments, revocations or losses.
- **Decision: kept.** The default is now 6 s (`cmd/consumer`, `internal/consumer`), deployed at 21:41 UTC and verified below.
- **Caveat.** The 10 s numbers come from the day before, not interleaved runs. The two ranges do not overlap.

**Checked: the 6 s timeout does not slow the baselines.** The three clean 6 s baselines above had a p99 of 4,105–4,244 ms. All of it came from spans, between 10 and 30 s into the load, while logs stayed under 1.91 s. Two controls followed, after a redeploy that made 6 s the default (22:16 UTC):

- **Timeline capture is not the trigger.** A 50k run with `TIMELINE=1` off had the same spans stall (`20261209T214549Z-baseline-50000-ctl-sanity`: 100 probes over 2 s between 10 and 30 s, p99 4,164 ms).
- **The session timeout is not the trigger.** Three pairs at 50k, alternating `SESSION_TIMEOUT=10s` and the 6 s default, `TIMELINE=0`. Every run started with a consumer rollout and a settled cluster.

| Pair | 10 s p99 | 6 s p99 |
|---|---:|---:|
| 1 | 1,894 ms | 1,927 ms |
| 2 | 5,386 ms | 4,299 ms |
| 3 | 4,014 ms | 2,004 ms |
| Median | 4,014 ms | 2,004 ms |

Spans stalls lasting 10–20 s hit 2 of the 3 runs at 10 s and 1 of the 3 at 6 s. Nothing was missing or duplicated in any run.

**Verified on the deployed default.** A kill-consumer run at 20k on the redeployed consumers, with no override, showed the group back to Stable with 2 members 6.8 s after the SIGKILL. It had been 6.6 s with the override, and the 10 s timeout would have taken about 10.6 s. p99 was 5,321 ms. No duplicates were rejected this time, because the kill landed between batches (`20261209T221725Z-kill-consumer-20000-st6-deployed`).

### Open: intermittent spans visibility stalls at 50,000 ev/s

**Definition.** A stall is at least 2 consecutive seconds of the load, by probe emit time, in which at least 80% of one signal's probes took more than 2 s. Probes run at 25/s per signal. In a typical stall all 25 spans probes in each of 3–5 seconds took 2–5 s.

**Where the stalls were** (clean-host runs, 30k and up):

| Runs | With a stall | Stall windows |
|---|---|---|
| 2026-12-09 evening, 50k (11 runs) | **7** | spans only. 6 started 18–21 s into the load (3–4 s each); others at 45 s and 78 s |
| 2026-12-09 sanity at 50k (19:59), 60k ramp (2 runs) | 0 | |
| 2026-12-09 75k ramp (3 runs) | 2 | run `200940Z`: 9 windows from 21 s on, in both logs and spans, up to 13 s long; run `201329Z`: spans and logs at 85–89 s; the profiled run had none |
| 2026-12-08 baselines at 30k, 40k, 50k (13 runs) | 0 | |
| 2026-12-08 codec test at 40k (6 runs) | **both slow LZ4 runs** | spans at 11, 35, 76 and 96 s, and at 76 and 108 s. This is the "slow on spans" left unexplained in the codec test. |
| 2026-12-08 kill-broker at 50k (6 runs, fault at 40 s) | 3 before the fault | spans at 21 s in all three |

So 50k p99 on the evening of 2026-12-09 ranged from **1.8 to 5.4 s**, against 1.60–1.75 s for the 9 clean baselines on 2026-12-08.

**The 75k ramp result is not pure capacity.** Run `200940Z` (p99 5,251 ms, the run that failed the ramp's 5 s rule) had stalls in both signals from 21 s on, and run `201329Z` (3,182 ms) had one at 85–89 s. The profiled run had none, and its p99 was 2,213 ms. OpenSearch's CPU and merge cost really did grow faster than the load at 75k (above). But part of the 75k tail is these stalls, so 75k is better read as "under 2.3 s without a stall, up to 5.3 s with them" than as a hard capacity limit.

What is known:

- **It is inside OpenSearch, not upstream.** During the stall the traces consumers had 0–1 records of lag and wrote a steady 20,000 spans/s, and the Collector sent a steady 20,000/s. The spans were written on time but became searchable late.
- **Refreshes were slower.** Across the node, average refresh time in the 10–30 s window was 227–256 ms in the three early-stall runs checked, against 114–141 ms in two runs without a stall. Search time per query did not change. Merge time was similar.
- **Not the cause:** the session timeout (control above), timeline capture (control above), and host memory (all these runs passed the gate, and the host compression rate did not differ between stalled and clean runs). No old-generation GC ran (0 collections). Heap was at 45% after the runs.

#### Per-index sampling and an OpenSearch restart (22:47–23:22 UTC)

`opensearch-indices.csv` (new, [opensearch-index-sample.sh](../../scripts/harness/opensearch-index-sample.sh)) records each `logs-*` and `spans-*` index every second: refreshes, flushes, merges, segment count and translog. `opensearch.csv` now also records the OpenSearch JVM's uptime. The time cap was about 2 hours. The stall definition and the analysis scripts are in [evidence/spans-stall/](evidence/spans-stall).

| Arm | Runs | OpenSearch uptime at load start | Stalls | p99 |
|---|---:|---|---:|---|
| Long-running OpenSearch, 50k | 3 | 5.9–6.0 h | 0 | 1,793–2,364 ms |
| Restarted OpenSearch, 50k | 3 | 1–8 min | 0 | 1,854–1,906 ms |
| 75k, to provoke a stall | 2 | 11–15 min | 1 (spans, 4 s) | 2,690 · 4,245 ms |
| 50k after those | 2 | 19–22 min | 0 | 1,704–1,725 ms |

All 10 runs were host-clean, with nothing missing or duplicated, and segment counts ran 0–37 per index in every run.

**Uptime: no link.** No stalls with OpenSearch up 6 h, and none minutes after a restart. Earlier in the evening, 7 of 11 runs at 50k stalled. In this window, 0 of 8 did.

**Segment count: no link to the level.** The one captured stall happened with only 9 segments in the spans index. It is linked to a **merge finishing** instead. Second by second, in the spans index of `20261209T231207Z-baseline-75000-repro` ([full table](evidence/spans-stall/stall-20261209T231207Z-by-second.txt)):

| Seconds into load | Refreshes completed | Refresh ms | Segments | Merges running | Worst spans probe emitted in that period |
|---|---:|---:|---:|---:|---|
| 9.3–11.4 | 1 per s | 111–220 | 4 → 9 | 0 | 1.3–1.6 s |
| 12.4–15.5 | **0** | 0 | 9 | **1** | 4.6, 5.1, 4.3, 3.3 s |
| 16.6 | 1 | **3,304** | **9 → 2** | 0 | 2.0 s |
| 17.7–19.8 | 1 per s | 97–663 | 5 → 10 | 0 | 1.3–1.4 s |

Throughout, the spans index took 25,000–35,000 docs/s, the translog grew steadily, no flush happened, the write queue was 0 and young GC was normal. Indexing kept going; **making new documents visible stopped** until the merge finished. The same thing in miniature happened at 8.3 s: a 751 ms refresh as segments went 9 → 2, too short to show as a stall.

Across all 10 runs ([per-run summary](evidence/spans-stall/refreshes-per-run.txt)), each index's longest refresh always coincided with a segment-count drop, that is, a merge finishing. Without a stall it took 564–1,555 ms; in the stall, 3,304 ms after a 4 s gap with no refresh. Translog flushes came about every 35 s at 50k (every 23 s at 75k), each at the 512 MB default threshold. None lined up with a stall, and the 18–21 s stall start seen earlier is before the first flush at 50k.

**Conclusion.** The spans stalls are refreshes held up behind a merge of the index's young segments. They are the tail of a pattern present in every run: the refresh that coincides with a merge finishing is slow, usually 0.5–1.5 s, occasionally 3–5 s. The usual 18–21 s start fits this: every run starts from an empty index, so the first merges of young segments happen at about the same point. It also explains why only spans or logs stalls at a time, why it varies from run to run, and why the slow LZ4 runs were slow.

**Still not known:**

- **Why the refresh waits for the merge.** The Lucene and OpenSearch locking behind it was not examined.
- **Why the stalls were frequent from 20:30 to 22:16 and rare afterwards.** It was 7 of 11 50k runs then, and 1 of 10 runs at 50–75k afterwards. Host memory, the session timeout, timeline capture and OpenSearch uptime were all ruled out.

**Not tried:** merge policy settings, such as a larger floor segment so young segments merge less often; more shards per index, for smaller merges; a different refresh interval.

## Host memory pressure on 2026-12-08 morning

The 2026-12-08 runs before 15:00 UTC are kept in [runs-20261208-host-pressure/](runs-20261208-host-pressure). They are **confounded by host memory pressure** and are not used for any conclusion above.

What happened:

1. **The memory was over-committed.** The Docker VM was raised from 7.75 to 14 GiB. On a 24 GiB Mac that already ran a 4 GiB Lima VM and a desktop LLM process holding about 5 GB, this over-committed the host.
2. **Results drifted for no visible reason.** All morning, results swung widely and worsened with no config change. At 07:14 a 50k run reached a p99 of 2.3 s with OpenSearch on 2.3 cores. At 07:53 a 30k run reached 36 s, with OpenSearch on 5.1 cores for 24,000 docs/s, about 3.5× the CPU per document.
3. **The Mac was found swapping.** At 08:35:56, during a 50k run, the Mac was:
   - doing about 164,000 page compressions/s and 14,000 swap-ins/s;
   - using 8,664 MB of its 10,240 MB of swap.

   These figures are in [vm_stat-0838.txt](evidence/host-memory/vm_stat-0838.txt). A `top` sample a few minutes later showed `kernel_task` at 175% CPU and the Docker VM process at 402% (about 4 cores). That sample was not saved. Idle, the Mac still swapped in 4,700 pages/s ([vm_stat-idle.txt](evidence/host-memory/vm_stat-idle.txt)).
4. **The fix was host memory, not a pipeline change.** The Lima VM and the LLM process were stopped. Swap-ins at idle fell to 6/s, and the same 14 GiB VM, same images and same config gave the clean-host results above.

**7.75 GiB vs 14 GiB.** Raising the VM's memory made results worse on this Mac, because the host could not back it. The VM size itself was not the problem; the Mac's free RAM was. The 2026-12-07 campaign (7.75 GiB VM) did not record host memory, and the same Lima VM and LLM process were running then too. So how much host pressure affected it is not known.

How bad it got: these runs were made without host sampling, so contamination cannot be marked run by run. All of them are treated as confounded.

| Runs | n | Acked ev/s median | p99 ms median (min–max) | Missing | Duplicates | What it was testing |
|---|---:|---|---|---:|---:|---|
| baseline-30000 | 3 | 29,982 | 2,536 (2,062–7,375) | 0 | 0 | first baselines on the 14 GiB VM |
| baseline-40000 | 3 | 39,977 | 3,548 (2,495–6,475) | 0 | 0 | |
| baseline-50000 | 3 | 49,970 | 2,449 (2,309–13,649) | 0 | 0 | |
| kill-broker-50000-before | 3 | 48,839 | 166,312 (143,220–≥180,000) | 0 | 0 | broker kill, pre-fix |
| kill-broker-50000-after | 3 | 49,617 | 70,717 (68,796–115,831) | 0 | 0 | broker kill, fixes with 16 records per poll |
| baseline-50000-ref | 3 | 49,962 | 26,242 (7,401–33,304) | 0 | 0 | 16 records per poll |
| baseline-50000-codec-default | 3 | 49,955 | 6,325 (3,706–6,744) | 0 | 0 | LZ4 codec |
| baseline-50000-bulk5000x2 | 3 | 49,961 | 56,683 (48,311–101,158) | 0 | 0 | 5,000 docs per bulk, 2 in flight |
| baseline-50000-ref2 | 3 | 49,947 | 37,283 (7,421–47,772) | 0 | 0 | back to 64 records per poll |
| baseline-50000-codec-default2 | 3 | 49,955 | 16,905 (5,592–19,659) | 0 | 0 | LZ4 codec |
| baseline-50000-probe25 | 3 | 49,422 | 48,975 (31,704–111,998) | 0 | 0 | cheaper probes |
| baseline-50000-probe25-codec-default | 3 | 49,938 | 16,234 (5,928–112,722) | 0 | 0 | cheaper probes + LZ4 |
| baseline-50000-cd | 3 | 49,727 | 34,441 (2,274–93,433) | 0 | 0 | LZ4 |
| baseline-50000-lean | 3 | 49,908 | 22,237 (4,314–75,268) | 0 | 0 | LZ4 + `resource` not indexed |
| baseline-50000-toxi | 3 | 49,961 | 53,303 (3,914–81,681) | 0 | 0 | LZ4 + toxiproxy in the path |
| baseline-50000-heap768 | 3 | 49,957 | 17,647 (10,986–67,031) | 0 | 0 | LZ4 + OpenSearch heap 768m |
| baseline-30000-final | 3 | 29,962 | 36,139 (35,534–67,315) | 0 | 0 | intended final runs, stopped when the swapping was found |
| baseline-40000-final | 3 | 39,965 | 71,418 (39,924–≥180,000) | 0 | 0 | |
| baseline-50000-final | 3 | 49,920 | 153,514 (65,918–≥180,000) | 0 | 0 | |
| baseline-50000-final-profiled | 1 | 44,294 | 107,435 | 0 | 0 | the only run that missed 50k throughput |

Every one of these tuning comparisons is confounded and none was used for a decision. The LZ4 codec had briefly been made the default from the `codec-default` sets; the clean re-test above reversed that. Even so, the pipeline lost nothing and stored nothing twice in any of them.

OpenSearch GC was checked during the first baselines: 1.4–3.1% of run time, max pause 245 ms, no full GC. It was not the cause ([evidence](evidence/host-pressure-morning/opensearch-gc-per-run.txt)).


## 2026-12-07 campaign, 7.75 GiB VM (23:00–23:58 UTC) — superseded by the clean-host campaign

Raw data is in [runs/](runs). This campaign is superseded by the 2026-12-08 clean-host campaign above: it ran on a 7.75 GiB VM, with 2 runs per rate, the older probe settings and toxiproxy always in the path, and without host-memory sampling. It is kept as the record of what was measured then.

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

**Bottleneck, as concluded on 2026-12-07 (superseded).** On the clean host on 2026-12-08, the same 50k load needed 3.2–3.3 of 10 cores in total, with 2.3–2.4 for OpenSearch and node CPU pressure around 1%, and met the 2 s p99. This campaign did not record host memory, so its 5.3-core OpenSearch sample and CPU pressure cannot be separated from host swapping. The original conclusion follows. Single-node OpenSearch indexing CPU, on a 10-vCPU VM that also runs Kafka, Prometheus and Kubernetes. At 50,000 ev/s OpenSearch indexes 40,000 documents/s, with one primary shard for logs and one for spans. CPU contention then pushes bulk write latency, and with it p99, past 2 s. A production deployment would scale this horizontally: OpenSearch data nodes and primary shards, with consumers scaled to match. None of that was tested here.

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

The loss results still stand: all of these runs had zero missing and zero duplicates. One difference from the 2026-12-07 main campaign: the 5k restart-collector run saw 84 client retries and a p99 of 18.3 s, against 0 retries and 1.96 s at 20k in the main campaign.

## What this does not show

- **Production scale.** It is one Kubernetes node on one laptop VM. The three Kafka brokers share one disk and one kernel, so RF 3 protects against a broker process dying, not against a disk or machine failing. OpenSearch is a single node with no replicas.
- **Measurement independence.** The load generator ran on the same physical machine, outside the VM but sharing its CPU and memory bus.
- **Statistical confidence.** Each configuration ran 3 times on 2026-12-08 and twice on 2026-12-07, not enough for confidence intervals. The same 50k baseline gave 1.60–1.75 s on 2026-12-08 and 1.8–5.4 s on 2026-12-09 (intermittent spans stalls, cause not found). The host-pressure and degraded-VM runs show how much the environment alone can move p99. The broker-kill before/after ranges overlap.
- **Hardware ceiling.** Everything runs on one 24 GiB Mac. The pipeline's VM, any other VMs and the desktop apps share that RAM, and when it runs short the results are about the Mac, not the pipeline. The host-health gate detects this; it does not prevent it.
- **Rates above 75,000 ev/s.** Not tested. The ramp stopped at 75,000 ev/s, the first rate to fail (p99 over 5 s in one of two runs), and 60,000 ev/s held throughput but not p99 under 2 s in both runs. Two runs per rate cannot place the latency limit more precisely.
- **Exact latency.** Latency has 100 ms polling resolution (50 ms on 2026-12-07) plus one query round trip, and includes the 1 s OpenSearch refresh.
- **Longer runs.** Each run is 120 s; longer soak tests were not run.
