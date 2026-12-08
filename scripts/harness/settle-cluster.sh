#!/usr/bin/env bash
# Wait until the cluster is back to a clean state before measuring: every pod
# ready, no under-replicated otlp-* partition, every partition led by its
# preferred replica (Prometheus, Strimzi's Kafka exporter). Up to 15 minutes.
set -uo pipefail
k=(kubectl --context "${SY_KUBE_CONTEXT:-kind-signalyard}" -n "${SY_NAMESPACE:-signalyard}")
prom="${SY_PROMETHEUS:-http://localhost:29090}"
q='sum(kafka_topic_partition_under_replicated_partition{topic=~"otlp-.*"}) + (count(kafka_topic_partition_leader_is_preferred{topic=~"otlp-.*"}) - sum(kafka_topic_partition_leader_is_preferred{topic=~"otlp-.*"}))'
for _ in $(seq 1 90); do
  notready="$("${k[@]}" get pods --no-headers 2>/dev/null | awk '$3 != "Completed" && $3 != "Succeeded" { split($2, a, "/"); if (a[1] != a[2]) n++ } END { print n + 0 }')"
  kafka="$(curl -fsS "$prom/api/v1/query" --data-urlencode "query=$q" 2>/dev/null | python3 -c 'import json,sys;r=json.load(sys.stdin)["data"]["result"];print(r[0]["value"][1] if r else "na")' 2>/dev/null || echo na)"
  if [[ "$notready" == 0 && "$kafka" == 0 ]]; then
    echo "cluster settled at $(date -u +%H:%M:%S)"
    exit 0
  fi
  sleep 10
done
echo "cluster did not settle (pods not ready: $notready, kafka: $kafka)" >&2
exit 1
