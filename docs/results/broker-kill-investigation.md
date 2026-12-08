# Broker kill at 50,000 ev/s: investigation

Every number below comes from the run folders linked in each section. The host is the same throughout: Apple M4 (4P+6E), 24 GiB, macOS 26.6.2. The cluster runs in a Docker Desktop VM with 10 vCPU, on one kind node. "Clean host" means the run's `host-verdict.txt` says `clean`: the Mac swapped pages back in at a mean of no more than 100/s, and no more than 1,000/s in any 5 s interval ([host-verdict.sh](../../scripts/harness/host-verdict.sh)).

## Symptom

In the 2026-12-07 campaign (7.75 GiB VM), one broker kill at 50,000 ev/s gave a p99 of **45.5 s**, against 2.2–3.8 s for the same rate without a fault. Storage was 29 s behind when the load ended. Nothing was lost and nothing was stored twice ([runs/20261207T234546Z-kill-broker-50000](runs/20261207T234546Z-kill-broker-50000)).

On 2026-12-08 morning, with the VM raised to 14 GiB, three repeats were much worse ([runs-20261208-host-pressure/*-kill-broker-50000-before](runs-20261208-host-pressure)):

- p99 median **166 s** (143 s to ≥180 s);
- drain 142 s;
- 293 probes never seen within 3 minutes;
- still 0 missing and 0 duplicates.

## Evidence

With `TIMELINE=1`, each kill-broker run also captures the following ([timeline-start.sh](../../scripts/harness/timeline-start.sh), [timeline-stop.sh](../../scripts/harness/timeline-stop.sh)):

- `kafkawatch.jsonl`: leaders, ISR, group state and per-partition committed lag every 250 ms / 1 s;
- Collector and consumer logs;
- Prometheus series at 1 s steps;
- OpenSearch indexing/merge counters every 1 s;
- per-pod CPU and node pressure every 5 s.

`go run ./tools/killtimeline DIR` lays these out in 5 s buckets around the fault.

What the morning runs showed:

| | Observed |
|---|---|
| Leader moves | The killed broker's 6 leaderships moved 1.3–4.4 s after the kill, and no partition was ever seen without a leader in a 250 ms sample. |
| Producer side | 0 OTLP client retries. The Collector logged only "unable to open connection" warnings for the dead broker; with `acks=all` and 2 of 3 replicas in sync, writes continued. |
| Restarted broker | Ready again after 74.5, 73.7 and 77.1 s (CPU request 250m). |
| Node CPU | Pressure (`cpu some` avg10) rose from about 9% before the kill to 60–70% after it; 7–10 of 10 cores busy. |
| OpenSearch | Indexed docs/s fell from about 43,000 to 5,000–25,000, against 40,000/s of demand, so the backlog grew for as long as the broker took to come back. |
| Consumers | In run 2, `consumer-logs` was OOMKilled at 04:41:20 (256Mi limit). Its group rebalanced from 04:41:23.97 to 04:41:45.12 (21.1 s) with its partitions idle. |

The OOM came from prefetch: the old client config allowed 8 MiB per partition and unlimited buffered fetches, and franz-go keeps fetched records decompressed (OTLP logs expand about 6.6× from lz4). A consumer that fell behind filled its memory with prefetched data.

## Fix

Commit `8ae4ddb` changed three things, none of which touch durability (`acks=all`, RF 3, `min.insync.replicas=2`, idempotent producer and synchronous translog are unchanged):

1. **Bounded prefetch:** 1 MiB per partition, 4 MiB per fetch, at most 2 fetches buffered.
2. **Kafka CPU request 1** instead of 250m, so a restarting broker gets a fair share of a busy node.
3. **Consumer memory 512Mi** (GOMEMLIMIT 400MiB) for logs and traces, in the follow-up commit `f561089`.

The first version also capped records per poll at 16. That made the 50k baselines worse (p99 median 2.4 s → 26 s, see `runs-20261208-host-pressure/*-baseline-50000-ref`), so it went back to 64.

## Measured result

In the morning runs (04:32–05:14), the fixes took the p99 median from 166 s (143 to ≥180 s) to 71 s (69–116 s), with the drain going from 142 s to 65 s and the broker's time to Ready from 74–77 s to 52–65 s ([`*-kill-broker-50000-before` and `*-after`](runs-20261208-host-pressure)). Host memory was not recorded during those runs. At 08:35 the Mac was found swapping the VM's memory heavily, with the same other processes running since before 04:00 (see [README § Host memory](README.md#host-memory-pressure-on-2026-12-08-morning)). So "before" was re-measured on a clean host with the pre-fix settings switched back on ([kb-before-config.sh](../../scripts/harness/kb-before-config.sh)). Everything else matched the final config: records per poll, codec, OpenSearch, probes. All six runs below are host-clean.

| 50,000 ev/s, broker `signalyard-dual-1` force-deleted 40 s in | Before fixes (clean host) | After fixes (clean host) |
|---|---|---|
| Runs | [`*-kill-broker-50000-before-fixes`](runs-20261208-clean) | [`*-kill-broker-50000-clean`](runs-20261208-clean) |
| p99 median (min–max) | **4,853 ms** (4,007–4,869) | **2,266 ms** (1,867–4,668) |
| p50 median | 863 ms | 845 ms |
| Worst single probe after the fault | 3.4 · 5.4 · 5.6 s | 2.2 · 5.2 · 2.8 s |
| Probes over 2 s after the fault | 145 · 272 · 163 | 18 · 113 · 65 |
| Last probe over 2 s, emitted at | +61 · +78 · +78 s | +60 · +62 · +60 s |
| Storage behind when the load ended (drain) | 0–1 s | 0–1 s |
| Broker Ready again after | 21.0 · 21.5 · 20.8 s | 21.2 · 21.4 · 20.9 s |
| Peak node CPU pressure | 19 · 7 · 16% | 9 · 6 · 12% |
| Max consumer lag (logs + traces records) | 28 · 19 · 17 | 20 · 4 · 15 |
| OOM kills / rebalances | 0 / 0 | 0 / 0 |
| Missing / duplicates | 0 / 0 | 0 / 0 |

At 20,000 ev/s on the clean host, three broker kills gave a p99 median of 1,653 ms (1,604–1,654), with the broker Ready in 20.8–21.4 s.

## Root cause

The 45.5 s and 166 s tails were not a Kafka or client failure. The leaders moved in seconds and the producers never retried. They were a **capacity collapse on a node with no CPU headroom**:

- the restarting broker's recovery and re-replication competed with OpenSearch for the same cores;
- OpenSearch's indexing rate fell below the 40,000 docs/s demand, so a backlog built for as long as the broker took to return;
- that backlog drained slowly, because spare capacity was small.

On the morning of 2026-12-08, the evidence points to the Mac itself as the main reason for the missing headroom. This was measured at 08:35, not during the 04:32 runs. Its 24 GiB was over-committed by the 14 GiB VM, a 4 GiB Lima VM and a desktop LLM process holding about 5 GB. macOS was compressing and swapping the VM's memory: 164,000 compressions/s and 14,000 swap-ins/s during a 50k load at 08:35:56 ([evidence](evidence/host-memory/vm_stat-0838.txt)). So the same work cost several times the CPU: OpenSearch needed 5.1 cores for 24,000 docs/s at 07:53, against 2.3 cores for 40,000 docs/s at 07:14 and on the clean host. The unbounded prefetch then turned a backlog into an OOM kill and a 21 s rebalance.

On a clean host the same kill costs little either way:
- the 50k node runs at about a third of its CPU;
- the broker is back in 21 s;
- lag never exceeds a few dozen records.

## Ruled out

- **Leader election time.** In every run where the killed broker led partitions, its 6 leaderships moved 1.3–4.4 s after the kill. In two clean runs it led nothing at the moment of the kill, and those two had the highest p99 of their sets: `155538Z` (after, 4.7 s) and `164448Z` (before, 4.9 s). In `164448Z` the leaders moved *back* to the restarted broker at +38.4 s (preferred-leader election). So failover time does not explain the tail. Whether the move back does was not isolated.
- **Producer retries and backoff.** There were 0 OTLP client retries in all twelve 50k broker-kill runs on 2026-12-08. In the six clean runs, the Collector's `receiver_refused` series stayed at 0, and its `send_failed` and `enqueue_failed` counters never appeared, meaning no failure was recorded. The morning runs' Collector queries failed (a harness bug, since fixed), so for them only the client retry count is available.
- **OpenSearch GC.** In the morning baselines GC took 1.4–3.1% of run time, with a max pause of 245 ms and no full GC ([evidence](evidence/host-pressure-morning/opensearch-gc-per-run.txt)).
- **Kafka CPU request alone.** On the clean host the broker was Ready in 21 s at both 250m and 1 CPU.

## What is still open

- **How much the fixes buy on a clean host.** The median p99 halves (4.9 s → 2.3 s) and the count of slow probes drops. But the ranges overlap: the worst "after" run, 4.7 s, is above the best "before" run, 4.0 s. Three runs each is too few to call that difference settled. The fixes stay because they remove the failure mode that was observed, an OOM kill under backlog, at no measured cost.
- **What made 2026-12-07 slow.** The 45.5 s on 2026-12-07 was not re-run. That campaign did not record host memory. The same Lima VM was running then, and one `top` sample in that campaign's profiled 50k run showed OpenSearch at 5.3 cores, against an average of 2.3–2.4 cores over the clean-host 50k runs. So host pressure is a likely contributor there too, but it was not measured.
