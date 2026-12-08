#!/usr/bin/env bash
# Set the CPU requests of OpenSearch and the Kafka brokers (an experiment:
# under contention the node's CPU is shared in proportion to requests), wait
# for the rollouts and for the cluster to settle.
#   scripts/harness/cpu-requests.sh OPENSEARCH_CPU KAFKA_CPU    e.g. 4 500m
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/chaos/lib.sh
os="${1:?opensearch cpu}"; kafka="${2:?kafka cpu}"
"${KUBECTL[@]}" patch statefulset opensearch --type=json \
  -p "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/resources/requests/cpu\",\"value\":\"$os\"}]" >/dev/null
"${KUBECTL[@]}" patch kafkanodepool dual --type=merge -p "{\"spec\":{\"resources\":{\"requests\":{\"cpu\":\"$kafka\"}}}}" >/dev/null
"${KUBECTL[@]}" rollout status statefulset/opensearch --timeout=300s >/dev/null
for _ in $(seq 1 60); do
  n="$("${KUBECTL[@]}" get pods -l strimzi.io/pool-name=dual -o jsonpath='{range .items[*]}{.spec.containers[0].resources.requests.cpu}{" "}{.status.containerStatuses[0].ready}{"\n"}{end}' | grep -c "^$kafka true" || true)"
  [[ "$n" == 3 ]] && break
  sleep 10
done
scripts/harness/settle-cluster.sh
event setup.cpu_requests opensearch="$os" kafka="$kafka"
