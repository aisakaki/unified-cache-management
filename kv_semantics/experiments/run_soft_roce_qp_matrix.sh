#!/usr/bin/env bash
set -euo pipefail

BENCH="$(cd "$(dirname "$0")" && pwd)/soft_roce_multi_qp_bench"
OUT_DIR="${1:-$(dirname "$0")/soft_roce_qp_matrix_results}"
REPEATS="${REPEATS:-3}"
RX_DEPTH="${RX_DEPTH:-128}"
mkdir -p "$OUT_DIR"

if ! rdma link show | grep -q 'rxe0/'; then
    rdma link add rxe0 type rxe netdev eth0
fi

run_case() {
    local family="$1" pressure="$2" mode="$3" qps="$4" groups="$5" local_wqes="$6" repeat="$7" port="$8"
    local wqes_per_group=$((qps * local_wqes))
    local prefix="${OUT_DIR}/${family}_${pressure}_${mode}_q${qps}_g${groups}_l${local_wqes}_r${repeat}"
    rm -f "${prefix}.server" "${prefix}.client"
    (timeout 600s "$BENCH" --server --mode "$mode" --qps "$qps" \
        --groups "$groups" --wqes-per-group "$wqes_per_group" \
        --rx-depth "$RX_DEPTH" --port "$port" >"${prefix}.server" 2>&1) &
    local server_pid=$!
    sleep 1
    timeout 600s "$BENCH" --client --mode "$mode" --qps "$qps" \
        --groups "$groups" --wqes-per-group "$wqes_per_group" \
        --rx-depth "$RX_DEPTH" --port "$port" >"${prefix}.client" 2>&1
    wait "$server_pid"
    cat "${prefix}.client" "${prefix}.server"
}

port=19100
for repeat in $(seq 1 "$REPEATS"); do
    # One WQE per QP per group. This isolates QP fan-out and the 1024-QP case.
    for qps in 1 4 16 64 256; do
        pressures=(low high)
        for pressure in "${pressures[@]}"; do
            groups=8
            if [[ "$pressure" == high ]]; then groups=64; fi
            for mode in GroupFence StagingBuffer; do
                run_case qp_scale "$pressure" "$mode" "$qps" "$groups" 1 "$repeat" "$port"
                port=$((port + 1))
            done
        done
    done

    # Keep QP count fixed and vary how many WQEs each QP contributes to one group.
    # The denser cases are kept at 64 QPs so the registered payload stays bounded.
    # 256 WQEs/QP/group is retained in the earlier smoke data, but the
    # 64-QP/64-group case can exceed this RXE host's receive resources. Use
    # stable densities for the comparable repeated matrix.
    for local_wqes in 1 32 128; do
        for pressure in low high; do
            groups=8
            if [[ "$pressure" == high ]]; then groups=64; fi
            for mode in GroupFence StagingBuffer; do
                run_case dispersion "$pressure" "$mode" 64 "$groups" "$local_wqes" "$repeat" "$port"
                port=$((port + 1))
            done
        done
    done
done
