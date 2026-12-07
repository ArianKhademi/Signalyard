# One CSV row of node pressure; run inside the kind node (sh -s < this file).
p() { sed -n "${2}p" "/proc/pressure/$1" | sed -E 's/.*avg10=([0-9.]+).*/\1/'; }
v() { awk -v k="$1" '$1 == k {print $2}' /proc/vmstat; }
echo "$(date -u +%H:%M:%S),$(p cpu 1),$(p io 1),$(p io 2),$(p memory 1),$(p memory 2),$(v pgmajfault),$(v pswpin),$(awk '/^MemAvailable/ {print $2}' /proc/meminfo)"
