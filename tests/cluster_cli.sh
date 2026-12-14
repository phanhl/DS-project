#!/usr/bin/env bash
# Integration checks for the Release binaries. Use an isolated local cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
export BASE_PORT="${BASE_PORT:-29310}" BUILD_DIR="${BUILD_DIR:-$PWD/build}"
RUN_DIR="$(mktemp -d)"
export RUN_DIR
cluster() { ./scripts/cluster.sh "$@"; }
kv() { "$BUILD_DIR/kv" --port "$BASE_PORT" "$@"; }
bench() { "$BUILD_DIR/kvbench" "$@" --lb "127.0.0.1:$BASE_PORT"; }
cleanup() {
    cluster stop
    if [ "$1" = 0 ]; then
        rm -f "$RUN_DIR"/*
        rmdir "$RUN_DIR"
    else
        echo "Test logs retained in $RUN_DIR" >&2
    fi
}
trap 'cleanup "$?"' EXIT

wait_for_output() {
    local pattern="$1" output
    shift
    for _ in {1..100}; do
        if output=$("$@" 2>&1) && grep -qF "$pattern" <<< "$output"; then return 0; fi
        sleep .15
    done
    echo "Expected '$pattern' from $*, got '$output'" >&2
    return 1
}

if cluster start 5 --mode full; then exit 1; fi
test ! -e "$RUN_DIR/lb.pid"
cluster start 5
kv status | grep -F 'replicas=1 (RF=2)'
kv put user:3 Minh
wait_for_output Minh kv local-get n2 user:3
cluster pause 1
cluster kill 2
sleep .15
cluster restart 2
wait_for_output 'state UNAVAILABLE' kv locate user:3
if result=$(kv get user:3 2>&1); then exit 1; fi
grep -q SLOT_UNAVAILABLE <<< "$result"
cluster resume 1
wait_for_output Minh kv get user:3
wait_for_output 'cluster: OK' kv status
wait_for_output '5 of 5 nodes READY' kv status
cluster stop

cluster start 5 --replicas 0
kv put user:3 only-copy
cluster pause 1
wait_for_output 'state UNAVAILABLE' kv locate user:3
if cluster leave 1; then exit 1; fi
cluster resume 1
wait_for_output only-copy kv get user:3
for cmd in stale propagation; do
    if result=$(bench "$cmd" --samples 1 --delays 0 --keys 1 --out "$RUN_DIR/empty.csv" 2>&1); then exit 1; fi
    grep -q 'require --replicas' <<< "$result"
    test ! -e "$RUN_DIR/empty.csv"
done
cluster stop

cluster start 5 --mode dynamic --replicas 2
bench load --seconds 0.1 --clients 1 --out "$RUN_DIR/load.csv"
test "$(wc -l < "$RUN_DIR/load.csv")" = 2
bench stale --samples 4 --delays 0 | grep '8 replica reads'
bench propagation --keys 3 --out "$RUN_DIR/prop.csv"
test "$(wc -l < "$RUN_DIR/prop.csv")" = 7

meta="$RUN_DIR/coordinator.meta"
pid="$(cat "$RUN_DIR/lb.pid")"
mv "$meta" "$meta.bak"
if cluster restart-lb; then exit 1; fi
echo corrupt > "$meta"
if cluster restart-lb; then exit 1; fi
test "$pid" = "$(cat "$RUN_DIR/lb.pid")"
kv status | grep '5 of 5 nodes READY'
mv "$meta.bak" "$meta"
cluster restart-lb
wait_for_output '5 of 5 nodes READY' kv status
mkdir "$meta.tmp"
if kv leave n1; then exit 1; fi
rmdir "$meta.tmp"
wait_for_output 'cluster: BLOCKED' kv status
if result=$(kv put user:3 blocked 2>&1); then exit 1; fi
grep -q COORDINATOR_METADATA_ERROR <<< "$result"
echo "Cluster CLI checks passed"
