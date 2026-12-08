# CPU time used so far by every pod on the node, one CSV row per pod
# (time,pod_uid,usage_usec); run inside the kind node (sh -s < this file).
# Diffs between samples give each pod's CPU use over the interval. Three extra
# rows cover the node as a whole (_node), everything outside pods (_system:
# kubelet, containerd) and all pods together (_kubepods).
now="$(date -u +%H:%M:%S)"
u() { awk '$1 == "usage_usec" {print $2}' "$1/cpu.stat"; }
find /sys/fs/cgroup -maxdepth 6 -type d -name '*-pod[0-9a-f]*.slice' 2>/dev/null | while read -r d; do
  uid="${d##*-pod}"; uid="${uid%.slice}"; uid="$(echo "$uid" | tr _ -)"
  echo "$now,$uid,$(u "$d")"
done
echo "$now,_node,$(u /sys/fs/cgroup)"
[ -d /sys/fs/cgroup/system.slice ] && echo "$now,_system,$(u /sys/fs/cgroup/system.slice)"
[ -d /sys/fs/cgroup/kubelet.slice/kubelet-kubepods.slice ] && echo "$now,_kubepods,$(u /sys/fs/cgroup/kubelet.slice/kubelet-kubepods.slice)"
