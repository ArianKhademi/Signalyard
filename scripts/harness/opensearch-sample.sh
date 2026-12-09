#!/usr/bin/env bash
# Every second until killed, one CSV row of OpenSearch's write thread pool,
# indexing, merge, refresh, young-GC and segment-count counters, and the JVM's
# uptime (opensearch.csv in the run directory).
osurl="${SY_OPENSEARCH:-http://localhost:29200}"
echo "time,write_active,write_queue,write_rejected,index_current,index_total,index_time_ms,merges_current,merges_total,merge_time_ms,refresh_total,refresh_time_ms,young_gc_ms,segments,search_query_total,search_query_ms,search_fetch_ms,uptime_ms"
while :; do
  curl -fsS --max-time 2 "$osurl/_nodes/stats/thread_pool,indices,jvm?filter_path=nodes.*.thread_pool.write,nodes.*.indices.indexing,nodes.*.indices.merges,nodes.*.indices.refresh,nodes.*.jvm.gc,nodes.*.jvm.uptime_in_millis,nodes.*.indices.segments.count,nodes.*.indices.search" 2>/dev/null |
    python3 -c '
import json,sys,datetime
n=list(json.load(sys.stdin)["nodes"].values())[0]
w=n["thread_pool"]["write"]; i=n["indices"]["indexing"]; m=n["indices"]["merges"]; r=n["indices"]["refresh"]
g=n["jvm"]["gc"]["collectors"]["young"]["collection_time_in_millis"]
t=datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3]
print(",".join(map(str,[t,w["active"],w["queue"],w["rejected"],i["index_current"],i["index_total"],i["index_time_in_millis"],m["current"],m["total"],m["total_time_in_millis"],r["total"],r["total_time_in_millis"],g,n["indices"]["segments"]["count"],n["indices"]["search"]["query_total"],n["indices"]["search"]["query_time_in_millis"],n["indices"]["search"]["fetch_time_in_millis"],n["jvm"]["uptime_in_millis"]])))' 2>/dev/null || true
  sleep 1
done
