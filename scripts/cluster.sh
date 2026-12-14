#!/usr/bin/env bash
# Runs a local cluster: N data nodes and one load balancer.
#
#   scripts/cluster.sh start [N] [options...]   N nodes (default 5) + LB (--mode full|dynamic, --replicas R, etc.)
#   scripts/cluster.sh stop                     stop everything
#   scripts/cluster.sh status                   cluster status
#   scripts/cluster.sh kill I                   crash node I (1..N+)
#   scripts/cluster.sh pause I | resume I       freeze / unfreeze node I
#   scripts/cluster.sh restart I                start node I again (empty)
#   scripts/cluster.sh join I                   add a new node I to a running dynamic cluster
#   scripts/cluster.sh leave I                  gracefully drain and stop node I
#   scripts/cluster.sh restart-lb               restart LB (preserving coordinator metadata)
#
# Ports: LB on BASE_PORT (8000), node I on BASE_PORT + I.
# Environment: BUILD_DIR (build), RUN_DIR (.cluster: logs, PID files, metadata), BASE_PORT (8000)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUILD="${BUILD_DIR:-$ROOT/build}"
RUN="${RUN_DIR:-$ROOT/.cluster}"
BASE_PORT="${BASE_PORT:-8000}"
for program in kvnode kvlb kv; do
    [ -x "$BUILD/$program" ] || { echo "missing $BUILD/$program: build first (cmake -B build && cmake --build build -j)" >&2; exit 1; }
done
mkdir -p "$RUN"

pid_of() { cat "$RUN/$1.pid" 2>/dev/null; }
running() { local pid; pid="$(pid_of "$1")" && [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; }
port_open() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

launch() {
    local name="$1" port="$2"
    shift 2
    port_open "$port" && { echo "port $port is already in use" >&2; return 1; }
    "$@" >>"$RUN/$name.log" 2>&1 &
    echo $! >"$RUN/$name.pid"
    for _ in $(seq 1 100); do
        running "$name" || break
        port_open "$port" && return 0
        sleep 0.05
    done
    echo "$name did not start on port $port:" >&2
    tail -5 "$RUN/$name.log" >&2
    return 1
}

node_list() {
    local out=""
    for i in $(seq 1 "$(cat "$RUN/size")"); do out+="127.0.0.1:$((BASE_PORT + i)),"; done
    echo "${out%,}"
}

start_node() { # I
    local port=$((BASE_PORT + $1))
    local mode
    mode="$(cat "$RUN/mode" 2>/dev/null || echo full)"
    local extra_opts
    extra_opts="$(cat "$RUN/node-options" 2>/dev/null || true)"
    if [ "$mode" = "dynamic" ]; then
        # shellcheck disable=SC2086
        launch "node-$1" "$port" "$BUILD/kvnode" --id "n$1" --port "$port" --mode dynamic \
            --lb "127.0.0.1:$BASE_PORT" --replicas "$(cat "$RUN/replicas")" $extra_opts
    else
        # shellcheck disable=SC2086
        launch "node-$1" "$port" "$BUILD/kvnode" --id "n$1" --port "$port" --peers "$(node_list)" $extra_opts
    fi
}

start_lb() {
    local mode
    mode="$(cat "$RUN/mode" 2>/dev/null || echo full)"
    if [ "$mode" = "dynamic" ]; then
        local lb_opts
        lb_opts="$(cat "$RUN/lb-options" 2>/dev/null || true)"
        # shellcheck disable=SC2086
        launch lb "$BASE_PORT" "$BUILD/kvlb" --port "$BASE_PORT" --mode dynamic \
            --replicas "$(cat "$RUN/replicas")" --expected-nodes "$(cat "$RUN/size")" \
            --meta-file "$RUN/coordinator.meta" --nodes "$(node_list)" $lb_opts "$@"
    else
        launch lb "$BASE_PORT" "$BUILD/kvlb" --port "$BASE_PORT" --nodes "$(node_list)"
    fi
}

wait_ready_count() {
    local want="$1"
    for _ in $(seq 1 200); do
        local out
        if out=$("$BUILD/kv" --lb "127.0.0.1:$BASE_PORT" status 2>/dev/null); then
            local ready
            ready=$(printf '%s\n' "$out" | grep -c ' READY ' || true)
            [ "$ready" -ge "$want" ] && return 0
        fi
        sleep 0.05
    done
    return 1
}

case "${1:-}" in
start)
    n="${2:-5}"
    [ "$n" -ge 1 ] 2>/dev/null || { echo "N must be a number" >&2; exit 2; }
    shift $(($# >= 2 ? 2 : 1))
    for f in "$RUN"/*.pid; do
        [ -e "$f" ] && running "$(basename "$f" .pid)" && { echo "already running; run: $0 stop" >&2; exit 1; }
    done

    mode="full"
    replicas="1"
    node_opts=()
    lb_opts=()
    while [ $# -gt 0 ]; do
        case "$1" in
            --mode) mode="${2:?}"; shift 2 ;;
            --replicas) replicas="${2:?}"; shift 2 ;;
            --check-ms|--lease-ms|--suspect-failures|--rebalance-delay-ms|--batch-slots)
                lb_opts+=("$1" "${2:?}"); shift 2 ;;
            *) node_opts+=("$1"); shift ;;
        esac
    done

    if [[ "$mode" == dynamic ]] && { [[ ! "$replicas" =~ ^(0|[1-9][0-9]{0,4})$ ]] || (( replicas >= n || replicas >= 16384 )); }; then
        echo "--replicas must be an integer from 0 to N-1" >&2
        exit 2
    fi
    rm -f "$RUN"/*.pid "$RUN"/*.log "$RUN/coordinator.meta" "$RUN/coordinator.meta.tmp"
    echo "$n" >"$RUN/size"
    echo "$mode" >"$RUN/mode"
    echo "$replicas" >"$RUN/replicas"
    echo "${node_opts[*]:-}" >"$RUN/node-options"
    echo "${lb_opts[*]:-}" >"$RUN/lb-options"

    if [ "$mode" = "dynamic" ]; then
        start_lb
        for i in $(seq 1 "$n"); do start_node "$i"; done
        wait_ready_count "$n" || { echo "cluster did not reach $n READY nodes" >&2; exit 1; }
    else
        for i in $(seq 1 "$n"); do start_node "$i"; done
        start_lb
    fi
    echo "up ($mode): $n nodes on ports $((BASE_PORT + 1))..$((BASE_PORT + n)), load balancer on $BASE_PORT"
    ;;
stop)
    pids=()
    for f in "$RUN"/*.pid; do
        [ -e "$f" ] || continue
        pids+=("$(cat "$f")")
        rm -f "$f"
    done
    for pid in "${pids[@]}"; do kill -CONT "$pid" 2>/dev/null || true; kill "$pid" 2>/dev/null || true; done
    for pid in "${pids[@]}"; do
        for _ in $(seq 1 100); do kill -0 "$pid" 2>/dev/null || break; sleep 0.05; done
    done
    echo "stopped ${#pids[@]} processes"
    ;;
status)
    "$BUILD/kv" --lb "127.0.0.1:$BASE_PORT" status
    ;;
kill | pause | resume)
    i="${2:?node number}"
    running "node-$i" || { echo "node $i is not running" >&2; exit 1; }
    case "$1" in kill) sig=KILL ;; pause) sig=STOP ;; resume) sig=CONT ;; esac
    kill -"$sig" "$(pid_of "node-$i")"
    echo "$1: node $i (port $((BASE_PORT + i)))"
    ;;
restart)
    i="${2:?node number}"
    running "node-$i" && { echo "node $i is still running" >&2; exit 1; }
    start_node "$i"
    echo "restarted node $i (empty RAM)"
    ;;
join)
    i="${2:?node number}"
    mode="$(cat "$RUN/mode" 2>/dev/null || echo full)"
    [ "$mode" = "dynamic" ] || { echo "join is only supported in --mode dynamic" >&2; exit 1; }
    running "node-$i" && { echo "node $i is already running" >&2; exit 1; }
    start_node "$i"
    for _ in $(seq 1 100); do
        if "$BUILD/kv" --lb "127.0.0.1:$BASE_PORT" status 2>/dev/null | grep -q "^n$i .* READY "; then
            echo "joined: node n$i (port $((BASE_PORT + i))) is READY"
            exit 0
        fi
        sleep 0.05
    done
    echo "node n$i started, waiting for READY"
    ;;
leave)
    i="${2:?node number}"
    mode="$(cat "$RUN/mode" 2>/dev/null || echo full)"
    [ "$mode" = "dynamic" ] || { echo "leave is only supported in --mode dynamic" >&2; exit 1; }
    "$BUILD/kv" --lb "127.0.0.1:$BASE_PORT" leave "n$i"
    if running "node-$i"; then
        kill "$(pid_of "node-$i")" 2>/dev/null || true
        rm -f "$RUN/node-$i.pid"
    fi
    echo "node n$i drained and stopped"
    ;;
restart-lb)
    mode="$(cat "$RUN/mode")"
    if [ "$mode" = "dynamic" ]; then
        # Use the coordinator's own parser before stopping a working LB.
        "$BUILD/kvlb" --mode dynamic --check-meta --meta-file "$RUN/coordinator.meta"
    fi
    if running lb; then
        kill "$(pid_of lb)" 2>/dev/null || true
        for _ in $(seq 1 100); do kill -0 "$(pid_of lb)" 2>/dev/null || break; sleep 0.05; done
        rm -f "$RUN/lb.pid"
    fi
    start_lb --require-meta
    echo "restarted lb on port $BASE_PORT"
    ;;
*)
    sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac
