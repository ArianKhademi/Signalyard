# Shared helpers for the chaos scripts. Source it; do not run it.
NS="${SY_NAMESPACE:-signalyard}"
KUBECTL=(kubectl --context "${SY_KUBE_CONTEXT:-kind-signalyard}" -n "$NS")

# event NAME [DETAIL...]: print a timestamped line and append it to
# $CHAOS_TIMELINE when the harness sets it, so faults can be lined up with
# the latency probes afterwards.
event() {
  local line
  # perl for milliseconds: BSD date has no %N.
  line="$(perl -MTime::HiRes=time -MPOSIX=strftime -e '$t = time; printf "%s.%03dZ", strftime("%Y-%m-%dT%H:%M:%S", gmtime $t), ($t - int $t) * 1000') $*"
  echo "$line"
  if [[ -n "${CHAOS_TIMELINE:-}" ]]; then echo "$line" >>"$CHAOS_TIMELINE"; fi
}

# pod_metric POD METRIC: sum of a metric's samples from the pod's /metrics,
# read through the API server proxy (the images are distroless, no curl).
pod_metric() {
  kubectl --context "${SY_KUBE_CONTEXT:-kind-signalyard}" get --raw \
    "/api/v1/namespaces/$NS/pods/$1:9464/proxy/metrics" 2>/dev/null |
    awk -v m="$2" '$1 == m || index($1, m"{") == 1 { s += $2 } END { printf "%d\n", s }'
}
