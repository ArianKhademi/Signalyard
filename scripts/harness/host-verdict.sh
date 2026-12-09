#!/usr/bin/env bash
# Decide whether a run's host was healthy, from the run's host.csv
# (host-sample.sh). Prints one line and writes it to DIR/host-verdict.txt:
#   clean: ...
#   host-contaminated: ...
# A run is host-contaminated when the host swapped pages back in at a mean of
# more than MAX_MEAN_SWAPINS pages/s over the run (default 100, the same bar
# as the idle check before a campaign) or more than MAX_PEAK_SWAPINS pages/s
# in any 5 s interval (default 1000), or compressed pages at a mean of more
# than MAX_MEAN_COMPRESSIONS pages/s (default 10000). Pages are 16 KiB on
# Apple silicon, so 100 pages/s is about 1.6 MiB/s of swap-in.
#
# The compression limit was added on 2026-12-09: with the VM's memory held
# in the compressor after other workloads stopped, a 50k run swapped in only
# 54 pages/s (clean by the swap-in limits) while the host compressed 42,910
# and decompressed 41,667 pages/s, node CPU pressure was 28% (2% clean) and
# p99 was 19 s. The 34 clean runs of 2026-12-08 compressed 0-7,040 pages/s
# (median 442). Exit status: 0 clean, 1 contaminated, 2 no data.
#   scripts/harness/host-verdict.sh DIR
set -uo pipefail
dir="${1:?run dir}"
csv="$dir/host.csv"
max_mean="${MAX_MEAN_SWAPINS:-100}"
max_peak="${MAX_PEAK_SWAPINS:-1000}"
max_comp="${MAX_MEAN_COMPRESSIONS:-10000}"
if [[ ! -s "$csv" ]] || (($(wc -l <"$csv") < 3)); then
  echo "no host data" | tee "$dir/host-verdict.txt"
  exit 2
fi
awk -F, -v mm="$max_mean" -v mp="$max_peak" -v mc="$max_comp" '
  NR == 2 { e0 = $2; s0 = $3; c0 = $5; pe = $2; ps = $3 }
  NR > 2 {
    dt = $2 - pe
    if (dt > 0) { r = ($3 - ps) / dt; if (r > peak) peak = r }
    pe = $2; ps = $3; e1 = $2; s1 = $3; c1 = $5; swap = $10; pct = $9
    if (minpct == "" || pct < minpct) minpct = pct
  }
  END {
    span = e1 - e0
    mean = span > 0 ? (s1 - s0) / span : 0
    comp = span > 0 ? (c1 - c0) / span : 0
    verdict = (mean > mm || peak > mp || comp > mc) ? "host-contaminated" : "clean"
    printf "%s: swap-ins mean %.0f/s, peak %.0f/s (limits %d, %d); compressions mean %.0f/s (limit %d); min free %s%%; swap used %s MB at end; %d s sampled\n", verdict, mean, peak, mm, mp, comp, mc, minpct, swap, span
    exit verdict == "clean" ? 0 : 1
  }' "$csv" | tee "$dir/host-verdict.txt"
exit "${PIPESTATUS[0]}"
