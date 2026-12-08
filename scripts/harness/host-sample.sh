#!/usr/bin/env bash
# Sample the macOS host's memory health every INTERVAL seconds (default 5)
# until killed, as CSV on stdout. The Docker VM's memory is ordinary host
# memory: when the host runs short, macOS compresses and swaps the VM's pages
# and everything inside the VM slows down without any sign of it in the
# guest's own memory counters. Counters are cumulative; rates are computed by
# host-verdict.sh.
#   time        UTC wall clock
#   epoch       seconds since 1970
#   swapins     pages swapped in since boot (vm_stat "Swapins")
#   swapouts    pages swapped out since boot
#   compressions, decompressions  pages since boot
#   compressor_pages  pages currently held by the compressor
#   free_pages  free pages
#   free_pct    kern.memorystatus_level (macOS's "memory free" percentage)
#   swap_used_mb
set -uo pipefail
interval="${INTERVAL:-5}"
echo "time,epoch,swapins,swapouts,compressions,decompressions,compressor_pages,free_pages,free_pct,swap_used_mb"
while :; do
  vm_stat | awk -v t="$(date -u +%H:%M:%S)" -v e="$(date +%s)" \
    -v pct="$(sysctl -n kern.memorystatus_level 2>/dev/null)" \
    -v swap="$(sysctl -n vm.swapusage | sed -E 's/.*used = ([0-9.]+)M.*/\1/')" '
    { gsub(/\./, "", $NF) }
    /^Swapins:/ { si = $NF }
    /^Swapouts:/ { so = $NF }
    /^Compressions:/ { c = $NF }
    /^Decompressions:/ { d = $NF }
    /^Pages occupied by compressor:/ { cp = $NF }
    /^Pages free:/ { f = $NF }
    END { print t "," e "," si "," so "," c "," d "," cp "," f "," pct "," swap }'
  sleep "$interval"
done
