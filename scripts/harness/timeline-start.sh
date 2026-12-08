#!/usr/bin/env bash
# Start the detailed timeline capture for one run (run.sh, TIMELINE=1):
#   kafkawatch.jsonl   leader/ISR changes (250 ms), group state and per-partition
#                      lag (1 s), from cmd/kafkawatch running in the cluster
# Prints the PIDs to stop afterwards.
set -euo pipefail
out="${1:?out dir}"
osurl="${SY_OPENSEARCH:-http://localhost:29200}"
k=(kubectl --context "${SY_KUBE_CONTEXT:-kind-signalyard}" -n "${SY_NAMESPACE:-signalyard}")
"${k[@]}" delete pod kafkawatch --ignore-not-found --wait=true >/dev/null
"${k[@]}" run kafkawatch --image=signalyard:dev --image-pull-policy=IfNotPresent \
  --restart=Never --labels=app.kubernetes.io/part-of=signalyard --command -- kafkawatch >/dev/null
"${k[@]}" wait --for=condition=Ready pod/kafkawatch --timeout=60s >/dev/null
"${k[@]}" logs -f kafkawatch >"$out/kafkawatch.jsonl" 2>&1 &
echo $!
