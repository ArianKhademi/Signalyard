#!/usr/bin/env bash
# Switch the deployment to the configuration from before the broker-kill
# fixes (commit 8ae4ddb), or back. Used to re-measure the "before" side of
# docs/results/broker-kill-investigation.md on the current build:
#   on   logs/traces consumers: unbounded prefetch (8 MiB per partition as
#        the old code set, franz-go's 50 MiB per fetch, no limit on buffered
#        fetches), 256Mi memory limit and GOMEMLIMIT 200MiB; Kafka brokers
#        request 250m CPU
#   off  the current defaults: bounded prefetch (code defaults), 512Mi and
#        GOMEMLIMIT 400MiB, Kafka brokers request 1 CPU
# Everything else (records per poll, codec, OpenSearch, probes) stays as
# deployed, so the comparison isolates the fixes.
#   scripts/harness/kb-before-config.sh on|off
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/chaos/lib.sh
deploys=(deploy/consumer-logs deploy/consumer-traces)
case "${1:?on|off}" in
  on)
    "${KUBECTL[@]}" set env "${deploys[@]}" FETCH_MAX_PARTITION_BYTES=8388608 \
      FETCH_MAX_BYTES=52428800 MAX_CONCURRENT_FETCHES=1000 GOMEMLIMIT=200MiB >/dev/null
    "${KUBECTL[@]}" set resources "${deploys[@]}" --limits=memory=256Mi --requests=memory=64Mi >/dev/null
    kafka=250m
    ;;
  off)
    "${KUBECTL[@]}" set env "${deploys[@]}" FETCH_MAX_PARTITION_BYTES- FETCH_MAX_BYTES- \
      MAX_CONCURRENT_FETCHES- GOMEMLIMIT=400MiB >/dev/null
    "${KUBECTL[@]}" set resources "${deploys[@]}" --limits=memory=512Mi --requests=memory=128Mi >/dev/null
    kafka=1
    ;;
  *) echo "usage: $0 on|off" >&2; exit 2 ;;
esac
for d in "${deploys[@]}"; do "${KUBECTL[@]}" rollout status "$d" --timeout=180s >/dev/null; done
os="$("${KUBECTL[@]}" get statefulset opensearch -o jsonpath='{.spec.template.spec.containers[0].resources.requests.cpu}')"
scripts/harness/cpu-requests.sh "$os" "$kafka"
event setup.kb_before_config "$1"
