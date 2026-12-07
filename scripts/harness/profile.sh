#!/usr/bin/env bash
# Capture where time goes while a load is running (start it first, e.g.
# make harness ...). Writes into DIR (default results/profiles/<time>):
#   consumer-<signal>.pprof   30 s CPU profile of one consumer per signal
#   otelcol.pprof             30 s CPU profile of the edge Collector
#   opensearch-hot-threads.txt
#   top.txt                   per-container CPU and memory (cgroup, kind node)
#   pressure.txt              node PSI (cpu, io, memory) every 5 s
#   scripts/harness/profile.sh [DIR] [SECONDS]
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
source scripts/chaos/lib.sh
dir="${1:-results/profiles/$(date -u +%Y%m%dT%H%M%SZ)}"
secs="${2:-30}"
node="${SY_KIND_NODE:-signalyard-control-plane}"
mkdir -p "$dir"
ctx="${SY_KUBE_CONTEXT:-kind-signalyard}"
raw() { kubectl --context "$ctx" get --raw "/api/v1/namespaces/$NS/pods/$1/proxy/$2"; }

for s in logs traces metrics; do
  pod="$("${KUBECTL[@]}" get pod -l "signalyard.io/signal=$s" -o jsonpath='{.items[0].metadata.name}')"
  raw "$pod:9464" "debug/pprof/profile?seconds=$secs" >"$dir/consumer-$s.pprof" &
done
col="$("${KUBECTL[@]}" get pod -l app.kubernetes.io/name=otelcol -o jsonpath='{.items[0].metadata.name}')"
raw "$col:1777" "debug/pprof/profile?seconds=$secs" >"$dir/otelcol.pprof" &

for _ in $(seq 1 $((secs / 5))); do
  docker exec "$node" sh -c 'date -u +%T; for r in cpu io memory; do printf "%s " $r; head -1 /proc/pressure/$r; done' >>"$dir/pressure.txt"
  sleep 5
done
raw "opensearch-0:9200" "_nodes/hot_threads?threads=5&interval=1s" >"$dir/opensearch-hot-threads.txt"
# No metrics-server on kind; read container stats from the runtime.
docker exec "$node" crictl stats 2>/dev/null | sed 's/\x1b\[[0-9;]*[A-Za-z]//g' >"$dir/top.txt"
wait
ls -la "$dir"
echo "inspect with: go tool pprof -top $dir/consumer-logs.pprof"
