#!/usr/bin/env bash
# Stop the timeline capture and collect what is only available afterwards:
#   otelcol.log     edge Collector logs since the load started (exporter
#                   errors and retries)
#   consumers.log   consumer logs since the load started (rebalances,
#                   revoked/lost partitions, write retries)
#   prom/*.json     Prometheus range queries over the run at 1 s resolution
#                   (scrape interval is 5 s): Collector queue size, send
#                   failures, enqueue failures; consumer lag, in-flight batches,
#                   write latency
#   scripts/harness/timeline-stop.sh OUT START_EPOCH END_EPOCH PID...
set -euo pipefail
out="${1:?out}"; start="${2:?start}"; end="${3:?end}"; shift 3
kill "$@" 2>/dev/null || true
k=(kubectl --context "${SY_KUBE_CONTEXT:-kind-signalyard}" -n "${SY_NAMESPACE:-signalyard}")
promurl="${SY_PROMETHEUS:-http://localhost:29090}"
since="$(( $(date +%s) - start + 30 ))s"
"${k[@]}" delete pod kafkawatch --ignore-not-found --wait=false >/dev/null
"${k[@]}" logs deploy/otelcol --all-containers --since="$since" --timestamps >"$out/otelcol.log" 2>&1 || true
for s in logs traces metrics; do
  "${k[@]}" logs -l signalyard.io/signal="$s" --since="$since" --timestamps --prefix --max-log-requests=10 \
    >>"$out/consumers.log" 2>&1 || true
done
mkdir -p "$out/prom"
q() {
  curl -fsS --get "$promurl/api/v1/query_range" --data-urlencode "query=$2" \
    --data-urlencode "start=$start" --data-urlencode "end=$end" --data-urlencode "step=1" \
    >"$out/prom/$1.json" 2>/dev/null || echo "query $1 failed" >&2
}
q otelcol_queue_size 'sum by (data_type) (otelcol_exporter_queue_size)'
# rate()/increase() drop __name__, so a single regex query over several
# metric names fails with "vector cannot contain metrics with the same
# labelset": query each name on its own.
for t in log_records spans metric_points; do
  q "otelcol_sent_rate_$t" "sum by (data_type) (rate(otelcol_exporter_sent_${t}_total[15s]))"
  q "otelcol_send_failed_$t" "sum(increase(otelcol_exporter_send_failed_${t}_total[15s]))"
  q "otelcol_enqueue_failed_$t" "sum(increase(otelcol_exporter_enqueue_failed_${t}_total[15s]))"
  q "otelcol_receiver_refused_$t" "sum(increase(otelcol_receiver_refused_${t}_total[15s]))"
done
q consumer_lag 'sum by (signal, partition) (signalyard_consumer_lag_records)'
q consumer_in_flight 'sum by (signal) (signalyard_consumer_batch_in_flight)'
q consumer_written_rate 'sum by (signal) (rate(signalyard_consumer_items_written_total[15s]))'
q consumer_write_p99 'histogram_quantile(0.99, sum by (signal, le) (rate(signalyard_consumer_write_duration_seconds_bucket[15s])))'
q consumer_fetch_errors 'sum by (signal) (increase(signalyard_consumer_fetch_errors_total[15s]))'
q consumer_write_retries 'sum by (signal) (increase(signalyard_consumer_write_retries_total[15s]))'
