#!/usr/bin/env bash
# The full measurement campaign: a baseline at each rate step to find the
# sustainable rate, then every chaos scenario at CHAOS_RATE. Each run waits
# for consumer lag to reach zero first so runs do not overlap, and starts from
# empty logs/spans indices (FRESH_INDICES=0 to keep them). REPEATS runs each
# baseline rate more than once: run-to-run variance on a laptop is large.
#   scripts/harness/campaign.sh                  (defaults below)
#   RATES="5000 10000" REPEATS=3 SCENARIOS="" DURATION=120 scripts/harness/campaign.sh
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
rates="${RATES-5000 10000 20000 30000 50000}"
chaos_rate="${CHAOS_RATE:-5000}"
dur="${DURATION:-120}"
repeats="${REPEATS:-1}"
export FRESH_INDICES="${FRESH_INDICES:-1}"
prom="${SY_PROMETHEUS:-http://localhost:29090}"

settle() {
  # Wait (up to 10 minutes) until every consumer group reports zero lag.
  for _ in $(seq 1 120); do
    lag="$(curl -fsS "$prom/api/v1/query" --data-urlencode 'query=sum(kafka_consumergroup_lag{consumergroup=~"signalyard-.*"}) or vector(0)' |
      sed -E 's/.*"value":\[[^,]*,"([^"]*)".*/\1/')"
    [[ "$lag" == 0 ]] && sleep 15 && return
    sleep 5
  done
  echo "lag did not settle (last: $lag)" >&2
}

# One run, repeated (up to HOST_RETRIES more times, default 3) while run.sh
# reports the host as contaminated (exit 75; see host-verdict.sh).
run() {
  local st
  for _ in $(seq 0 "${HOST_RETRIES:-3}"); do
    scripts/harness/run.sh "$@" && return 0
    st=$?
    ((st == 75)) || return "$st"
    echo "rerunning $* after a host-contaminated run" >&2
    settle
  done
  echo "still host-contaminated after ${HOST_RETRIES:-3} reruns: $*" >&2
  return 75
}

# Run SCENARIO at RATE COUNT times, settling before each (used for repeats of
# one chaos scenario: ONLY="kill-broker 50000 3").
if [[ -n "${ONLY:-}" ]]; then
  read -r s r n <<<"$ONLY"
  for _ in $(seq 1 "$n"); do
    settle
    run "$s" "$r" "$dur"
  done
  exit 0
fi
for r in $rates; do
  for _ in $(seq 1 "$repeats"); do
    settle
    run baseline "$r" "$dur"
  done
done
for s in ${SCENARIOS-kill-broker kill-consumer slow-opensearch restart-collector}; do
  settle
  run "$s" "$chaos_rate" "$dur"
done
go run ./tools/resultstable $(ls -d results/runs/*)
