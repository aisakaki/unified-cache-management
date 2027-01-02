#!/usr/bin/env bash
set -euo pipefail

BENCH="$(cd "$(dirname "$0")" && pwd)/soft_roce_lifetime_bench"
OUT_DIR="${1:-$(dirname "$0")/soft_roce_results}"
mkdir -p "$OUT_DIR"

if ! rdma link show | grep -q 'rxe0/'; then
    rdma link add rxe0 type rxe netdev eth0
fi

run_case() {
    local mode="$1" groups="$2" wqes="$3" repeat="$4" port="$5"
    local prefix="${OUT_DIR}/${mode}_${groups}_${wqes}_r${repeat}"
    rm -f "${prefix}.server" "${prefix}.client"
    (timeout 240s "$BENCH" --server --mode "$mode" --groups "$groups" \
        --wqes-per-group "$wqes" --port "$port" >"${prefix}.server" 2>&1) &
    local server_pid=$!
    sleep 1
    timeout 240s "$BENCH" --client --mode "$mode" --groups "$groups" \
        --wqes-per-group "$wqes" --port "$port" >"${prefix}.client" 2>&1
    wait "$server_pid"
    cat "${prefix}.client" "${prefix}.server"
}

for repeat in 1 2 3; do
    run_case GroupFence 128 128 "$repeat" "$((18530 + repeat * 10))"
    run_case StagingBuffer 128 128 "$repeat" "$((18531 + repeat * 10))"
    run_case GroupFence 64 1024 "$repeat" "$((18532 + repeat * 10))"
    run_case StagingBuffer 64 1024 "$repeat" "$((18533 + repeat * 10))"
done
