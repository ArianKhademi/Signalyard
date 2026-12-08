#!/usr/bin/env bash
# Shared Docker VM lock for projects that share one Docker Desktop VM on this Mac.
#   docker-lock.sh acquire   # waits while another project holds ~/.docker-vm.lock
#   docker-lock.sh release   # deletes the lock only if this project holds it
#   docker-lock.sh status
# The lock file holds "<project> <UTC time>". Creation is atomic (noclobber).
set -euo pipefail

LOCK="${DOCKER_VM_LOCK:-$HOME/.docker-vm.lock}"
PROJECT="${LOCK_PROJECT:-Signalyard}"
POLL="${LOCK_POLL:-30}"

holder() { [[ -f "$LOCK" ]] && awk '{print $1; exit}' "$LOCK" || true; }

case "${1:-}" in
  acquire)
    announced=""
    while :; do
      if ( set -o noclobber; printf '%s %s\n' "$PROJECT" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >"$LOCK" ) 2>/dev/null; then
        echo "docker-lock: acquired by $PROJECT"
        exit 0
      fi
      h="$(holder)"
      if [[ "$h" == "$PROJECT" ]]; then
        echo "docker-lock: already held by $PROJECT ($(cat "$LOCK"))"
        exit 0
      fi
      if [[ -z "$announced" ]]; then
        echo "docker-lock: held by '$(cat "$LOCK" 2>/dev/null)'; waiting"
        announced=1
      fi
      sleep "$POLL"
    done
    ;;
  release)
    if [[ "$(holder)" == "$PROJECT" ]]; then
      rm -f "$LOCK"
      echo "docker-lock: released"
    else
      echo "docker-lock: not held by $PROJECT; left alone"
    fi
    ;;
  status)
    if [[ -f "$LOCK" ]]; then cat "$LOCK"; else echo "free"; fi
    ;;
  *)
    echo "usage: $0 acquire|release|status" >&2
    exit 2
    ;;
esac
