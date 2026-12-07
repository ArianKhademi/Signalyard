#!/usr/bin/env bash
# Rolling restart of the edge Collector. The new pod starts before the old one
# stops; the old one stops its receivers, then waits for in-flight Kafka
# writes. Senders see their connections reset and retry the same request.
#   scripts/chaos/restart-collector.sh
set -euo pipefail
source "$(dirname "$0")/lib.sh"
event chaos.start restart-collector
"${KUBECTL[@]}" rollout restart deploy/otelcol >/dev/null
event chaos.fault restart-collector rollout=started
"${KUBECTL[@]}" rollout status deploy/otelcol --timeout=300s >/dev/null
event chaos.recovered restart-collector rollout=complete
