#!/usr/bin/env bash
# Set OpenSearch's heap and memory limit (an experiment), restart it and wait
# for the cluster to settle.   scripts/harness/opensearch-heap.sh 768m 2560Mi
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/chaos/lib.sh
heap="${1:?heap}"; mem="${2:?memory limit}"
"${KUBECTL[@]}" patch statefulset opensearch --type=json -p "[
  {\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/env/3/value\",\"value\":\"-Xms$heap -Xmx$heap\"},
  {\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/resources/requests/memory\",\"value\":\"$mem\"},
  {\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/resources/limits/memory\",\"value\":\"$mem\"}]" >/dev/null
"${KUBECTL[@]}" rollout status statefulset/opensearch --timeout=300s >/dev/null
scripts/harness/settle-cluster.sh
event setup.opensearch_heap heap="$heap" limit="$mem"
