#!/usr/bin/env bash
set -euo pipefail

BENCH="$(cd "$(dirname "$0")" && pwd)/soft_roce_multi_qp_bench"
OUT_DIR="${1:-$(dirname "$0")/soft_roce_lifecycle_matrix_results}"
REPEATS="${REPEATS:-1}"
mkdir -p "$OUT_DIR"

if ! rdma link show | grep -q 'rxe0/'; then
    rdma link add rxe0 type rxe netdev eth0
fi

run_case() {
    local label="$1" mode="$2" qps="$3" groups="$4" wqes="$5" repeat="$6" port="$7"
    local prefix="${OUT_DIR}/${label}_${mode}_q${qps}_g${groups}_w${wqes}_r${repeat}"
    rm -f "${prefix}.server" "${prefix}.client"
    (timeout 300s "$BENCH" --server --mode "$mode" --qps "$qps" \
        --groups "$groups" --wqes-per-group "$wqes" --port "$port" \
        >"${prefix}.server" 2>&1) &
    local server_pid=$!
    sleep 1
    timeout 300s "$BENCH" --client --mode "$mode" --qps "$qps" \
        --groups "$groups" --wqes-per-group "$wqes" --port "$port" \
        >"${prefix}.client" 2>&1
    wait "$server_pid"
    cat "${prefix}.client" "${prefix}.server"
}

port=19000
for repeat in $(seq 1 "$REPEATS"); do
    # Vary group size relative to the 128-WQE per-QP signal period.
    for spec in "group_under_period 128" "group_equals_period 512" "group_over_period 1024"; do
        read -r label wqes <<<"$spec"
        for mode in GroupFence StagingBuffer; do
            run_case "$label" "$mode" 4 64 "$wqes" "$repeat" "$port"
            port=$((port + 1))
        done
    done
    # Keep the total WQEs per group fixed while changing the number of QPs.
    for qps in 1 4 16 64; do
        for mode in GroupFence StagingBuffer; do
            run_case "qp_scale" "$mode" "$qps" 64 1024 "$repeat" "$port"
            port=$((port + 1))
        done
    done
    # Keep the group shape fixed and vary the number of outstanding groups.
    for spec in "pressure_low 8" "pressure_high 64"; do
        read -r label groups <<<"$spec"
        for mode in GroupFence StagingBuffer; do
            run_case "$label" "$mode" 4 "$groups" 1024 "$repeat" "$port"
            port=$((port + 1))
        done
    done
done
