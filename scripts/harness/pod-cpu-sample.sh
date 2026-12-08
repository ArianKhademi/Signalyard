# CPU time used so far by every pod on the node, one CSV row per pod
# (time,pod_uid,usage_usec); run inside the kind node (sh -s < this file).
# Diffs between samples give each pod's CPU use over the interval.
now="$(date -u +%H:%M:%S)"
find /sys/fs/cgroup -maxdepth 6 -type d -name '*pod*' 2>/dev/null | while read -r d; do
  case "$d" in */*pod*/*) continue ;; esac # pod level only, not containers
  [ -f "$d/cpu.stat" ] || continue
  uid="${d##*pod}"; uid="${uid%.slice}"; uid="$(echo "$uid" | tr _ -)"
  echo "$now,$uid,$(awk '$1 == "usage_usec" {print $2}' "$d/cpu.stat")"
done
