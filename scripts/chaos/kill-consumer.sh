#!/usr/bin/env bash
# Kill one consumer pod mid-batch: poll its signalyard_consumer_batch_in_flight
# gauge until a batch is being written, then delete the pod with no grace
# period (SIGKILL, no offset commit). Some of that batch has reached storage
# but its offsets were never committed, so the group redelivers it to another
# consumer; deterministic document IDs make the rewrite a no-op, visible as a
# rise in signalyard_consumer_items_duplicate_total.
#   scripts/chaos/kill-consumer.sh [logs|traces|metrics]   (default logs)
set -euo pipefail
source "$(dirname "$0")/lib.sh"
signal="${1:-logs}"
pod="$("${KUBECTL[@]}" get pod -l "signalyard.io/signal=$signal" \
  --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')"
[[ -n "$pod" ]] || { echo "no running consumer for $signal" >&2; exit 1; }
event chaos.start kill-consumer pod="$pod"
for _ in $(seq 1 400); do
  if [[ "$(pod_metric "$pod" signalyard_consumer_batch_in_flight)" -gt 0 ]]; then break; fi
  sleep 0.05
done
inflight="$(pod_metric "$pod" signalyard_consumer_batch_in_flight)"
"${KUBECTL[@]}" delete pod "$pod" --grace-period=0 --force --wait=false >/dev/null 2>&1
event chaos.fault kill-consumer pod="$pod" batch_in_flight="$inflight"
"${KUBECTL[@]}" rollout status "deploy/consumer-$signal" --timeout=300s >/dev/null
event chaos.recovered kill-consumer deploy="consumer-$signal" ready
