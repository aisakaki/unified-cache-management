#!/usr/bin/env bash
set -euo pipefail

BENCH="$(cd "$(dirname "$0")" && pwd)/soft_roce_multi_qp_bench"
OUT_DIR="${1:-$(dirname "$0")/soft_roce_qp64_results}"
mkdir -p "$OUT_DIR"

if ! rdma link show | grep -q 'rxe0/'; then
    rdma link add rxe0 type rxe netdev eth0
fi

run_case() {
    local mode="$1" repeat="$2" port="$3"
    local prefix="${OUT_DIR}/${mode}_q64_r${repeat}"
    rm -f "${prefix}.server" "${prefix}.client"
    (timeout 300s "$BENCH" --server --mode "$mode" --qps 64 \
        --groups 64 --wqes-per-group 4096 --port "$port" \
        >"${prefix}.server" 2>&1) &
    local server_pid=$!
    sleep 1
    timeout 300s "$BENCH" --client --mode "$mode" --qps 64 \
        --groups 64 --wqes-per-group 4096 --port "$port" \
        >"${prefix}.client" 2>&1
    wait "$server_pid"
    cat "${prefix}.client" "${prefix}.server"
}

for repeat in 1 2 3; do
    run_case GroupFence "$repeat" "$((18810 + repeat * 2))"
    run_case StagingBuffer "$repeat" "$((18811 + repeat * 2))"
done
