#!/usr/bin/env bash
# Start the detailed timeline capture for one run (run.sh, TIMELINE=1):
#   kafkawatch.jsonl   leader/ISR changes (250 ms), group state and per-partition
#                      lag (1 s), from cmd/kafkawatch running in the cluster
#   opensearch.csv     every 1 s: write thread pool active/queue/rejected,
#                      indexing ops in flight and totals, from _nodes/stats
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
(
  echo "time,write_active,write_queue,write_rejected,index_current,index_total,index_time_ms"
  while :; do
    curl -fsS --max-time 2 "$osurl/_nodes/stats/thread_pool,indices?filter_path=nodes.*.thread_pool.write,nodes.*.indices.indexing" 2>/dev/null |
      python3 -c '
import json,sys,datetime
n=list(json.load(sys.stdin)["nodes"].values())[0]
w=n["thread_pool"]["write"]; i=n["indices"]["indexing"]
t=datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3]
print(f"{t},{w[\"active\"]},{w[\"queue\"]},{w[\"rejected\"]},{i[\"index_current\"]},{i[\"index_total\"]},{i[\"index_time_in_millis\"]}")' 2>/dev/null || true
    sleep 1
  done
) >"$out/opensearch.csv" &
echo $!
