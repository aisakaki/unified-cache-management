# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# SPDX-License-Identifier: MIT
"""Report memory and completion work for selective versus full signaling.

This is a deterministic resource model. It uses the current SQ depth and
SGEGroup layout and does not claim to measure NIC or AIV hardware throughput.
"""

from __future__ import annotations

from dataclasses import dataclass
from math import ceil


SQ_DEPTH = 128
CQE_BYTES_ESTIMATE = 64
SGE_BYTES = 4168
SGES_PER_GROUP = 1024
SGE_GROUP_HEADER = 256
SGE_GROUP_BYTES = SGE_GROUP_HEADER + SGES_PER_GROUP * SGE_BYTES
COMMAND_BYTES = 4160
MAX_INFLIGHT_WQE = 8192
SEND_BUFFER_BYTES = ceil(MAX_INFLIGHT_WQE / SGES_PER_GROUP) * SGE_GROUP_BYTES
STAGING_BYTES_PER_QP = SQ_DEPTH * COMMAND_BYTES


@dataclass(frozen=True)
class Path:
    name: str
    poll_batch: int


def report(path: Path, qps: int, wqes: int, period: int, staging: bool) -> None:
    per_qp = ceil(wqes / qps)
    cqe_per_qp = ceil(per_qp / period)
    cqe = cqe_per_qp * qps
    poll_calls = ceil(cqe_per_qp / path.poll_batch) * qps
    # A periodic CQE retires the whole preceding SQ prefix. The CPU batch
    # size adds lag only when every WQE is signaled and several CQEs are
    # drained in one ibv_poll_cq call.
    avg_lag = (period - 1) / 2 if period != 1 else (path.poll_batch - 1) / 2
    max_lag = period - 1 if period != 1 else path.poll_batch - 1
    cq_bytes = qps * SQ_DEPTH * CQE_BYTES_ESTIMATE
    staging_bytes = qps * STAGING_BYTES_PER_QP if staging else 0
    print(
        f"{path.name:4s} qps={qps:2d} mode={'all' if period == 1 else '1/128':5s} "
        f"send={SEND_BUFFER_BYTES / 2**20:7.2f}MiB "
        f"cq={cq_bytes / 2**20:7.3f}MiB "
        f"staging={staging_bytes / 2**20:7.2f}MiB "
        f"cqe={cqe:8d} poll_calls={poll_calls:8d} "
        f"avg_reclaim_lag={avg_lag:6.1f}wqe max={max_lag:3d}wqe"
    )


def main() -> None:
    print(f"sge_group={SGE_GROUP_BYTES / 2**20:.3f}MiB send_buffer={SEND_BUFFER_BYTES / 2**20:.3f}MiB")
    print(f"staging_per_qp={STAGING_BYTES_PER_QP / 2**20:.3f}MiB cqe_stride_estimate={CQE_BYTES_ESTIMATE}B")
    for path in (Path("CPU", 16), Path("AIV", 1)):
        for qps in (1, 8, 32):
            for period in (1, 128):
                # Selective signaling is paired with the current AIV staging
                # experiment. Full signaling models direct source reuse after
                # each CQE, so its extra staging is zero.
                report(path, qps, 1_000_000, period, staging=(period == 128))


if __name__ == "__main__":
    main()
