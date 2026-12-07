#!/usr/bin/env bash
# Kill one consumer mid-batch. On the kind node itself (so nothing waits on the
# API server), poll the consumer's signalyard_consumer_batch_in_flight gauge
# and SIGKILL its process the moment it reads 1: a batch is being written and
# its offsets are not committed. Part of that batch may already be in storage;
# the group redelivers it (to the restarted container or the other replica),
# and deterministic document IDs turn the rewrite into rejected duplicates,
# visible as a rise in signalyard_consumer_items_duplicate_total. The kubelet
# restarts the container, as it would after a crash or an OOM kill.
#
# KILL_DELAY (seconds, default 0.01) waits after the gauge reads 1 so the kill
# tends to land while the bulk request is being written rather than before it
# is sent. Whether storage already had part of the batch shows afterwards as
# duplicates rejected on redelivery, which the script records.
#   scripts/chaos/kill-consumer.sh [logs|traces|metrics]   (default logs)
set -euo pipefail
source "$(dirname "$0")/lib.sh"
signal="${1:-logs}"
delay="${KILL_DELAY:-0.01}"
prom="${SY_PROMETHEUS:-http://localhost:29090}"
# Duplicates rejected for this signal over the last N seconds. increase()
# copes with the killed process's counter starting again from zero.
dups_since() {
  curl -fsS "$prom/api/v1/query" --data-urlencode "query=sum(increase(signalyard_consumer_items_duplicate_total{signal=\"$signal\"}[${1}s])) or vector(0)" |
    sed -E 's/.*"value":\[[^,]*,"([^"]*)".*/\1/'
}
node="${SY_KIND_NODE:-signalyard-control-plane}"
read -r pod ip cid < <("${KUBECTL[@]}" get pod -l "signalyard.io/signal=$signal" \
  --field-selector=status.phase=Running \
  -o jsonpath='{.items[0].metadata.name} {.items[0].status.podIP} {.items[0].status.containerStatuses[0].containerID}{"\n"}')
[[ -n "${pod:-}" ]] || { echo "no running consumer for $signal" >&2; exit 1; }
cid="${cid#containerd://}"
event chaos.start kill-consumer pod="$pod"
# Prints how many polls it took and the gauge line it acted on.
out="$(docker exec "$node" sh -c '
  pid=$(crictl inspect -o go-template --template "{{.info.pid}}" '"$cid"')
  n=0
  while [ $n -lt 20000 ]; do
    n=$((n+1))
    line=$(curl -s --max-time 1 http://'"$ip"':9464/metrics | grep "^signalyard_consumer_batch_in_flight")
    case "$line" in *" 1") sleep '"$delay"'; kill -9 "$pid"; echo "polls=$n kill_delay_s='"$delay"'"; exit 0;; esac
  done
  echo "polls=$n no batch seen in flight"; exit 1')" || { event chaos.error kill-consumer "$out"; exit 1; }
killed_at=$(date +%s)
event chaos.fault kill-consumer pod="$pod" signal=SIGKILL "$out"
# Wait for the kubelet to see the death and the container to come back.
restarts() { "${KUBECTL[@]}" get pod "$pod" -o jsonpath='{.status.containerStatuses[0].restartCount}'; }
r0="$(restarts)"
for _ in $(seq 1 120); do [[ "$(restarts)" != "$r0" ]] && break; sleep 0.5; done
"${KUBECTL[@]}" wait pod "$pod" --for=condition=Ready --timeout=300s >/dev/null
event chaos.recovered kill-consumer pod="$pod" ready restarts="$(restarts)"
# Redelivery happens after the group notices (session timeout 10 s); give it
# time (and a scrape or two), then record how much of the batch had already
# reached storage.
sleep 40
event chaos.redelivery kill-consumer duplicates_rejected_since_kill="~$(printf "%.0f" "$(dups_since $(( $(date +%s) - killed_at + 15 )))")"
