#!/usr/bin/env bash
# Builds and tests three ways; fails on any compiler warning or failed test:
#   1. Release build
#   2. AddressSanitizer + UndefinedBehaviorSanitizer (memory errors, UB)
#   3. ThreadSanitizer (data races: every node is multi-threaded)
#
#   scripts/check.sh          all three
#   scripts/check.sh quick    Release only
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
failed=0

check() { # NAME DIR CMAKE-ARGS...
    local name="$1" dir="$2"
    shift 2
    local log="$dir/check.log"
    mkdir -p "$dir"
    if ! { cmake -B "$dir" -S . "$@" && cmake --build "$dir" -j "$(nproc)"; } >"$log" 2>&1; then
        echo "FAIL  $name: build failed, see $log"
        failed=1
        return
    fi
    local warnings result
    warnings=$(grep -c "warning:" "$log")
    if result=$("$dir/kv_tests" 2>>"$log" | tee -a "$log" | tail -1) && [ "$warnings" -eq 0 ]; then
        echo "ok    $name: $result, 0 warnings"
    else
        echo "FAIL  $name: $result, $warnings warnings, see $log"
        failed=1
    fi
}

check release build -DCMAKE_BUILD_TYPE=Release
if [ "${1:-}" != quick ]; then
    check "asan+ubsan" build-asan -DCMAKE_BUILD_TYPE=Debug -DSANITIZE=address
    check tsan build-tsan -DCMAKE_BUILD_TYPE=Debug -DSANITIZE=thread
fi
exit $failed
