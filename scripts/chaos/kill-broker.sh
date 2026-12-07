#!/usr/bin/env bash
# Kill one Kafka broker pod (each node is broker and KRaft controller) with no
# grace period, the closest thing to pulling its power. Strimzi recreates it;
# the script waits until it is Ready again. Topics are RF 3 with
# min.insync.replicas 2 and producers use acks=all, so writes continue on the
# two survivors.
#   scripts/chaos/kill-broker.sh [NODE_ID]   (default 1)
set -euo pipefail
source "$(dirname "$0")/lib.sh"
id="${1:-1}"
pod="signalyard-dual-$id"
event chaos.start kill-broker pod="$pod"
"${KUBECTL[@]}" delete pod "$pod" --grace-period=0 --force --wait=false >/dev/null 2>&1
event chaos.fault kill-broker pod="$pod" deleted
sleep 5
"${KUBECTL[@]}" wait pod "$pod" --for=condition=Ready --timeout=600s >/dev/null
event chaos.recovered kill-broker pod="$pod" ready
