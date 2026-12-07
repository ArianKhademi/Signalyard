#!/usr/bin/env bash
# Rolling restart of the edge Collector. The new pod starts before the old one
# stops; the old one stops its receivers, then waits for in-flight Kafka
# writes. Senders see their connections reset and retry the same request.
#   scripts/chaos/restart-collector.sh
set -euo pipefail
source "$(dirname "$0")/lib.sh"
old="$("${KUBECTL[@]}" get pod -l app.kubernetes.io/name=otelcol -o jsonpath='{.items[*].metadata.name}')"
event chaos.start restart-collector old="$old"
"${KUBECTL[@]}" rollout restart deploy/otelcol >/dev/null
event chaos.fault restart-collector rollout=started
# rollout status can return before the controller has seen the restart, so
# wait until none of the old pods is left.
for _ in $(seq 1 300); do
  now="$("${KUBECTL[@]}" get pod -l app.kubernetes.io/name=otelcol -o jsonpath='{.items[*].metadata.name}')"
  gone=1
  for p in $old; do [[ " $now " == *" $p "* ]] && gone=0; done
  ((gone)) && break
  sleep 1
done
"${KUBECTL[@]}" rollout status deploy/otelcol --timeout=300s >/dev/null
event chaos.recovered restart-collector new="$now" old_pods_gone=$gone
