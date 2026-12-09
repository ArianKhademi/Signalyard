#!/usr/bin/env bash
# Every second until killed, one CSV row per logs-*/spans-* index of its
# refresh, flush, merge, segment-count, translog and indexing counters
# (primaries; the indices have no replicas), for opensearch-indices.csv in the
# run directory. Node-level counters (opensearch.csv) cannot tell the spans
# index from the logs index; these can.
osurl="${SY_OPENSEARCH:-http://localhost:29200}"
echo "time,index,docs,index_total,index_time_ms,refresh_total,refresh_time_ms,refresh_listeners,flush_total,flush_time_ms,merges_current,merges_total,merge_time_ms,merge_docs,segments,translog_ops,translog_bytes,translog_uncommitted_ops,translog_uncommitted_bytes"
while :; do
  curl -fsS --max-time 2 "$osurl/logs-*,spans-*/_stats/docs,indexing,refresh,flush,merge,segments,translog?level=indices&filter_path=indices.*.primaries" 2>/dev/null |
    python3 -c '
import json,sys,datetime
t=datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3]
for name,v in sorted(json.load(sys.stdin).get("indices",{}).items()):
    p=v["primaries"]; r=p["refresh"]; f=p["flush"]; m=p["merges"]; tl=p["translog"]; i=p["indexing"]
    print(",".join(map(str,[t,name,p["docs"]["count"],i["index_total"],i["index_time_in_millis"],r["total"],r["total_time_in_millis"],r.get("listeners",0),f["total"],f["total_time_in_millis"],m["current"],m["total"],m["total_time_in_millis"],m["total_docs"],p["segments"]["count"],tl["operations"],tl["size_in_bytes"],tl["uncommitted_operations"],tl["uncommitted_size_in_bytes"]])))' 2>/dev/null || true
  sleep 1
done
