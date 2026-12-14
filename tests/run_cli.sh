#!/usr/bin/env bash
# Check each foreground launch without opening sockets or starting a cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
BUILD_DIR=$(mktemp -d)
trap 'rm -rf "$BUILD_DIR"' EXIT
export BUILD_DIR PATH="$BUILD_DIR:$PATH"
for prog in kvlb kvnode kv; do
    cat >"$BUILD_DIR/$prog" <<'STUB'
#!/usr/bin/env bash
printf '%s' "${0##*/}"
printf ' <%s>' "$@"
STUB
done
cat >"$BUILD_DIR/ip" <<'STUB'
#!/usr/bin/env bash
[[ "$*" == "-4 route get 192.168.1.10" ]] || exit 1
echo '192.168.1.10 dev eth0 src 192.168.1.21 uid 1000'
STUB
chmod +x "$BUILD_DIR"/*

expect() {
    local want=$1 got
    shift
    got=$(./run "$@")
    [[ "$got" == "$want" ]] || { echo "Unexpected ./run $* -> $got" >&2; exit 1; }
}
reject() {
    local code=0
    ./run "$@" >/dev/null 2>&1 || code=$?
    [[ $code == 2 ]] || { echo "Expected usage error from ./run $*" >&2; exit 1; }
}

expect 'kvlb <--host> <127.0.0.1> <--expected-nodes> <2>' lb
expect 'kvlb <--host> <127.0.0.1> <--expected-nodes> <5>' lb 5
expect 'kvlb <--host> <192.168.1.10> <--expected-nodes> <3>' lb 3 192.168.1.10
expect 'kvlb <--host> <192.168.1.10> <--expected-nodes> <2>' lb 192.168.1.10
expect 'kvnode <--id> <n2> <--host> <127.0.0.1> <--port> <8002> <--lb> <127.0.0.1:8000>' node 2
expect 'kvnode <--id> <n1> <--host> <192.168.1.21> <--port> <8001> <--lb> <192.168.1.10:8000>' node 1 192.168.1.10
expect 'kvnode <--id> <n3> <--host> <192.168.1.23> <--port> <8003> <--lb> <192.168.1.11:8000>' node n3 192.168.1.11 192.168.1.23
expect 'kv <--lb> <127.0.0.1:8000>' kv
expect 'kv <--lb> <192.168.1.10:8000>' kv 192.168.1.10
expect 'kv <--lb> <192.168.1.10:8000> <put> <key> <two words>' kv 192.168.1.10 put key "two words"
expect 'kv <--lb> <127.0.0.1:8000> <status>' kv status
reject lb 1
reject lb 3 192.168.1.300
reject node 0
reject node 57536
reject node 1 192.168.1.11
reject node 1 192.168.1.10 127.0.0.1
reject node 1 192.168.1.10 0.0.0.0
reject kv 192.168.1.10:1234
echo 'Terminal launch checks passed'
