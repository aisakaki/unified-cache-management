#!/usr/bin/env bash
set -euo pipefail

BENCH="$(cd "$(dirname "$0")" && pwd)/soft_roce_multi_qp_bench"
OUT_DIR="${1:-$(dirname "$0")/soft_roce_multi_qp_results}"
QPS="${QPS:-4}"
mkdir -p "$OUT_DIR"

if ! rdma link show | grep -q 'rxe0/'; then
    rdma link add rxe0 type rxe netdev eth0
fi

run_case() {
    local mode="$1" groups="$2" wqes="$3" repeat="$4" port="$5"
    local prefix="${OUT_DIR}/${mode}_${groups}_${wqes}_q${QPS}_r${repeat}"
    rm -f "${prefix}.server" "${prefix}.client"
    (timeout 300s "$BENCH" --server --mode "$mode" --qps "$QPS" \
        --groups "$groups" --wqes-per-group "$wqes" --port "$port" \
        >"${prefix}.server" 2>&1) &
    local server_pid=$!
    sleep 1
    timeout 300s "$BENCH" --client --mode "$mode" --qps "$QPS" \
        --groups "$groups" --wqes-per-group "$wqes" --port "$port" \
        >"${prefix}.client" 2>&1
    wait "$server_pid"
    cat "${prefix}.client" "${prefix}.server"
}

for repeat in 1 2 3; do
    run_case GroupFence 128 128 "$repeat" "$((18630 + repeat * 10))"
    run_case StagingBuffer 128 128 "$repeat" "$((18631 + repeat * 10))"
    run_case GroupFence 64 1024 "$repeat" "$((18632 + repeat * 10))"
    run_case StagingBuffer 64 1024 "$repeat" "$((18633 + repeat * 10))"
done
