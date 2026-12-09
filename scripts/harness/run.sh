#!/usr/bin/env bash
# Run one load (and optional chaos) scenario against the kind deployment and
# keep everything it produced in one directory:
#   report.json   loadgen report: rates, per-signal latency, loss, duplicates
#   probes.csv    every latency probe (signal, emit, seen, latency)
#   timeline.log  load start/end and the chaos script's fault/recovery times
#   hardware.txt  host, Docker VM and node capacity, image versions
#   pods-*.txt    pod restarts before and after (unplanned restarts show here)
#   pod-terminations.txt  last termination reason of every restarted container
#   node.csv      every 5 s: node pressure (PSI avg10), major page faults,
#                 swap-ins and available memory (kind only)
#   pods-cpu.csv  every 5 s: cumulative CPU time of every pod (cgroup
#                 usage_usec); pod-uids.txt maps the UIDs to pod names
#   opensearch.csv  every 1 s: write thread pool, indexing, merge, refresh and
#                 young-GC counters, and the OpenSearch JVM's uptime
#   opensearch-indices.csv  every 1 s, per logs-*/spans-* index: refresh,
#                 flush, merge, segment-count, translog and indexing counters
#   consumer-env.txt  the consumer deployments' environment for the run
#   loadgen.log   loadgen's progress log
#   kafkawatch.jsonl, otelcol.log, consumers.log, prom/
#                 only with TIMELINE=1: see scripts/harness/timeline-start.sh
#                 and timeline-stop.sh
#   loadgen-host.csv  every 5 s: the loadgen process's CPU % and RSS on the
#                 macOS host (it runs natively, outside the Docker VM) and the
#                 host's 1-minute load average
#   host.csv      every 5 s: the macOS host's swap-ins, swap-outs, compressor
#                 activity and free memory (scripts/harness/host-sample.sh)
#   host-verdict.txt  clean or host-contaminated (scripts/harness/host-verdict.sh)
#   indices.txt   logs-*/spans-* doc counts and store sizes after the run
#
# A host-contaminated run (the Mac swapped the VM's memory back in faster than
# host-verdict.sh allows) is moved to results/runs-host-contaminated/ and the
# script exits 75, so campaign.sh runs it again. HOST_GATE=0 keeps such runs
# in place and exits with the loadgen's status as before.
#
#   scripts/harness/run.sh SCENARIO [RATE] [DURATION_SECONDS]
#   SCENARIO: baseline | kill-broker | kill-consumer | slow-opensearch | restart-collector
#
# The fault fires at FAULT_AT seconds into the load (default: a third of the
# duration). Extra loadgen flags go in LOADGEN_FLAGS. RUN_LABEL is appended to
# the run directory name (tools/resultstable -summary groups by it). FRESH_INDICES=1 deletes
# the logs-* and spans-* indices first, so runs start from the same state.
#
# toxiproxy is only in the consumers' path for slow-opensearch: the script
# routes the logs and traces consumers through it before the load starts and
# back to OpenSearch directly when the run ends.
#
# Grafana is scaled to zero for the run (it is not in the data path, and on a
# laptop VM its memory and CPU come out of the pipeline's budget); dashboards
# read Prometheus afterwards. Set KEEP_GRAFANA=1 to leave it running.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
scenario="${1:?scenario}"
rate="${2:-5000}"
dur="${3:-120}"
fault_at="${FAULT_AT:-$((dur / 3))}"
otlp="${SY_OTLP:-localhost:24317}"
osurl="${SY_OPENSEARCH:-http://localhost:29200}"
promurl="${SY_PROMETHEUS:-http://localhost:29090}"
ctx="${SY_KUBE_CONTEXT:-kind-signalyard}"
ns="${SY_NAMESPACE:-signalyard}"

case "$scenario" in
  baseline) fault=() ;;
  kill-broker) fault=(scripts/chaos/kill-broker.sh "${BROKER:-1}") ;;
  kill-consumer) fault=(scripts/chaos/kill-consumer.sh "${SIGNAL:-logs}") ;;
  slow-opensearch) fault=(scripts/chaos/slow-opensearch.sh "${LATENCY_MS:-500}" "${SLOW_SECONDS:-$((dur / 3))}") ;;
  restart-collector) fault=(scripts/chaos/restart-collector.sh) ;;
  *) echo "unknown scenario $scenario" >&2; exit 2 ;;
esac

out="results/runs/$(date -u +%Y%m%dT%H%M%SZ)-$scenario-$rate${RUN_LABEL:+-$RUN_LABEL}"
mkdir -p "$out"
export CHAOS_TIMELINE="$ROOT/$out/timeline.log"
source scripts/chaos/lib.sh

go build -o bin/loadgen ./cmd/loadgen
if [[ "${KEEP_GRAFANA:-0}" != 1 ]]; then
  kubectl --context "$ctx" -n "$ns" scale deploy/grafana --replicas=0 >/dev/null
fi
scripts/harness/hardware.sh >"$out/hardware.txt" 2>&1 || true
if [[ "${FRESH_INDICES:-0}" == 1 ]]; then
  curl -fsS -XDELETE "$osurl/logs-*,spans-*" >/dev/null
  sleep 10
fi
kubectl --context "$ctx" -n "$ns" get pods -o wide >"$out/pods-before.txt"
# Consumer settings for this run (variants are applied with kubectl set env).
for d in consumer-logs consumer-traces consumer-metrics; do
  echo "$d $(kubectl --context "$ctx" -n "$ns" get deploy "$d" -o jsonpath='{range .spec.template.spec.containers[0].env[*]}{.name}={.value} {end}')"
done >"$out/consumer-env.txt"

node="${SY_KIND_NODE:-signalyard-control-plane}"
sample_node() {
  echo "time,cpu_some,io_some,io_full,mem_some,mem_full,pgmajfault,pswpin,mem_available_kb" >"$out/node.csv"
  echo "time,pod_uid,usage_usec" >"$out/pods-cpu.csv"
  while :; do
    docker exec -i "$node" sh -s <scripts/harness/node-sample.sh >>"$out/node.csv" 2>/dev/null
    docker exec -i "$node" sh -s <scripts/harness/pod-cpu-sample.sh >>"$out/pods-cpu.csv" 2>/dev/null
    sleep 5
  done
}
# Static (mirror) pods' cgroups carry the config hash, not the API UID.
pod_uids() {
  kubectl --context "$ctx" get pods -A --no-headers \
    -o custom-columns='UID:.metadata.uid,NAME:.metadata.name,MIRROR:.metadata.annotations.kubernetes\.io/config\.mirror' |
    awk '{print $1, $2} $3 != "<none>" {print $3, $2}'
}
pod_uids >"$out/pod-uids.txt"
sample_node &
sampler=$!
scripts/harness/opensearch-sample.sh >"$out/opensearch.csv" &
ossampler=$!
scripts/harness/opensearch-index-sample.sh >"$out/opensearch-indices.csv" &
osisampler=$!
scripts/harness/host-sample.sh >"$out/host.csv" &
hostsampler=$!
cleanup() {
  kill "$sampler" "$ossampler" "$osisampler" "$hostsampler" ${lgsampler:-} 2>/dev/null || true
  pod_uids >>"$out/pod-uids.txt" 2>/dev/null || true
  if [[ "$scenario" == slow-opensearch ]]; then scripts/chaos/toxiproxy-route.sh off || true; fi
}
trap cleanup EXIT
if [[ "$scenario" == slow-opensearch ]]; then
  scripts/chaos/toxiproxy-route.sh on
  sleep 15 # let the restarted consumers join their groups before the load
fi

tl_pids=()
tl_start=$(date +%s)
if [[ "${TIMELINE:-0}" == 1 ]]; then
  while read -r pid; do tl_pids+=("$pid"); done < <(scripts/harness/timeline-start.sh "$out")
  sleep 3
fi
event load.start scenario="$scenario" rate="$rate" duration_s="$dur"
# shellcheck disable=SC2086
bin/loadgen -endpoint "$otlp" -opensearch "$osurl" -prometheus "$promurl" \
  -rate "$rate" -duration "${dur}s" -scenario "$scenario" -env loadtest \
  -out "$out/report.json" -probe-csv "$out/probes.csv" ${LOADGEN_FLAGS:-} \
  >"$out/loadgen.log" 2>&1 &
lg=$!
sample_loadgen() {
  echo "time,loadgen_cpu_pct,loadgen_rss_kb,host_load1" >"$out/loadgen-host.csv"
  while kill -0 "$lg" 2>/dev/null; do
    read -r cpu rss < <(ps -o %cpu=,rss= -p "$lg" 2>/dev/null || echo "- -")
    load1="$(sysctl -n vm.loadavg | awk '{print $2}')"
    echo "$(date -u +%H:%M:%S),$cpu,$rss,$load1" >>"$out/loadgen-host.csv"
    sleep 5
  done
}
sample_loadgen &
lgsampler=$!

if ((${#fault[@]})); then
  sleep "$fault_at"
  "${fault[@]}" || event chaos.error "${fault[*]}" exit=$?
fi
status=0
wait "$lg" || status=$?
event load.done scenario="$scenario" loadgen_exit="$status"
if [[ "${TIMELINE:-0}" == 1 ]]; then
  scripts/harness/timeline-stop.sh "$out" "$tl_start" "$(date +%s)" "${tl_pids[@]}" || true
fi
kubectl --context "$ctx" -n "$ns" get pods -o wide >"$out/pods-after.txt"
curl -fsS "$osurl/_cat/indices/logs-*,spans-*?v&bytes=b&h=index,docs.count,store.size,pri.store.size" \
  >"$out/indices.txt" 2>/dev/null || true
# Why anything restarted (OOMKilled, Error, ...): the last termination of
# every container that has one.
kubectl --context "$ctx" -n "$ns" get pods --no-headers \
  -o custom-columns='POD:.metadata.name,RESTARTS:.status.containerStatuses[*].restartCount,REASON:.status.containerStatuses[*].lastState.terminated.reason,EXIT:.status.containerStatuses[*].lastState.terminated.exitCode,AT:.status.containerStatuses[*].lastState.terminated.finishedAt' |
  awk '$2 != "0"' >"$out/pod-terminations.txt"
grep '"msg":"result"\|"body":"result"' "$out/loadgen.log" || tail -5 "$out/loadgen.log"
echo "results in $out"
[[ "${KEEP_GRAFANA:-0}" == 1 ]] || echo "grafana is scaled to 0; kubectl -n $ns scale deploy/grafana --replicas=1 to view dashboards"
kill "$hostsampler" 2>/dev/null || true
wait "$hostsampler" 2>/dev/null || true
if ! scripts/harness/host-verdict.sh "$out" && [[ "${HOST_GATE:-1}" == 1 ]] &&
  grep -q '^host-contaminated' "$out/host-verdict.txt"; then
  mkdir -p results/runs-host-contaminated
  mv "$out" results/runs-host-contaminated/
  echo "host-contaminated: moved to results/runs-host-contaminated/$(basename "$out")"
  exit 75
fi
exit "$status"
