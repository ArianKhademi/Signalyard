#!/usr/bin/env bash
# Inject latency between the consumers and OpenSearch with toxiproxy. The
# consumers must be routed through toxiproxy:9201 first
# (scripts/chaos/toxiproxy-route.sh on; scripts/harness/run.sh does it for this
# scenario). Probes and the query API go to OpenSearch directly, so measured
# latency includes the slowdown only once.
#   scripts/chaos/slow-opensearch.sh [LATENCY_MS] [SECONDS]   (default 500 60)
#   scripts/chaos/slow-opensearch.sh --clear
set -euo pipefail
source "$(dirname "$0")/lib.sh"
cli=("${KUBECTL[@]}" exec deploy/toxiproxy -- /toxiproxy-cli)
clear_toxic() { "${cli[@]}" toxic remove -n slow opensearch >/dev/null 2>&1 || true; }
if [[ "${1:-}" == "--clear" ]]; then
  clear_toxic
  event chaos.recovered slow-opensearch cleared
  exit 0
fi
ms="${1:-500}"
secs="${2:-60}"
jitter=$((ms / 5))
clear_toxic
trap clear_toxic EXIT
event chaos.start slow-opensearch latency_ms="$ms" jitter_ms="$jitter" seconds="$secs"
"${cli[@]}" toxic add -n slow -t latency -a "latency=$ms" -a "jitter=$jitter" opensearch >/dev/null
event chaos.fault slow-opensearch toxic=added
sleep "$secs"
clear_toxic
trap - EXIT
event chaos.recovered slow-opensearch toxic=removed
