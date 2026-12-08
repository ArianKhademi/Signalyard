#!/usr/bin/env bash
# Run a baseline set for each consumer-environment variant, labelled, then put
# the default environment back. Each VARIANT is LABEL=ENV1,ENV2 (ENV as
# NAME=VALUE, applied to the logs and traces consumers; "ref" means no change):
#   RATE=50000 REPEATS=3 scripts/harness/variants.sh ref "codec-default=OPENSEARCH_CODEC=default"
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
source scripts/chaos/lib.sh
deploys=(deploy/consumer-logs deploy/consumer-traces)
reset() {
  "${KUBECTL[@]}" set env "${deploys[@]}" OPENSEARCH_CODEC- OPENSEARCH_RESOURCE_INDEXED- BULK_DOCS- BULK_CONCURRENCY- OPENSEARCH_REFRESH_INTERVAL- OPENSEARCH_URL=http://opensearch:9200 >/dev/null
  for d in "${deploys[@]}"; do "${KUBECTL[@]}" rollout status "$d" --timeout=180s >/dev/null; done
}
trap reset EXIT
for v in "$@"; do
  label="${v%%=*}"
  reset
  if [[ "$v" == *=* ]]; then
    IFS=, read -ra envs <<<"${v#*=}"
    "${KUBECTL[@]}" set env "${deploys[@]}" "${envs[@]}" >/dev/null
    for d in "${deploys[@]}"; do "${KUBECTL[@]}" rollout status "$d" --timeout=180s >/dev/null; done
    sleep 15
  fi
  echo "variant $label: ${v#*=}"
  RUN_LABEL="$label" ONLY="${SCENARIO:-baseline} ${RATE:-50000} ${REPEATS:-3}" scripts/harness/campaign.sh
done
