#!/usr/bin/env bash
# Route the logs and traces consumers through toxiproxy (on) or straight to
# OpenSearch (off, the default in deploy/k8s). Only the slow-opensearch
# scenario turns it on, so no other run pays for the extra hop.
#   scripts/chaos/toxiproxy-route.sh on|off
set -euo pipefail
source "$(dirname "$0")/lib.sh"
case "${1:?on|off}" in
  on) url="http://toxiproxy:9201" ;;
  off) url="http://opensearch:9200" ;;
  *) echo "usage: $0 on|off" >&2; exit 2 ;;
esac
deploys=(deploy/consumer-logs deploy/consumer-traces)
current="$("${KUBECTL[@]}" get deploy/consumer-logs -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="OPENSEARCH_URL")].value}')"
if [[ "$current" == "$url" ]]; then
  event chaos.route toxiproxy="$1" changed=false
  exit 0
fi
"${KUBECTL[@]}" set env "${deploys[@]}" OPENSEARCH_URL="$url" >/dev/null
for d in "${deploys[@]}"; do "${KUBECTL[@]}" rollout status "$d" --timeout=180s >/dev/null; done
event chaos.route toxiproxy="$1" opensearch_url="$url"
