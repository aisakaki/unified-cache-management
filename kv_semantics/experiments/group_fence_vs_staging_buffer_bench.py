#!/usr/bin/env python3
"""Host-side lifecycle benchmark for GroupFence and StagingBuffer submission.

This benchmark does not require RDMA hardware. It measures the software work
that differs between the two lifetime strategies:

* GroupFence: WQEs keep referencing the original group buffer. Each group emits a
  tail CQE on every QP that it touched before the source group can be reused.
* StagingBuffer: each WQE is copied into a provider-owned per-QP StagingBuffer ring. CQEs
  are emitted at ``signal_period`` and StagingBuffer slots are reclaimed at CQE.

The benchmark reports process CPU time and measured copy traffic. It does not
claim to measure NIC CQE latency, PCIe bandwidth, or hardware DRAM counters.
"""

from __future__ import annotations

import argparse
import ctypes
import json
import math
import os
import platform
import statistics
import sys
import time
from collections import deque
from dataclasses import asdict, dataclass
from typing import Iterable, List


DEFAULT_PAYLOAD = 4160
DEFAULT_SIGNAL_PERIOD = 128
DEFAULT_STAGE_DEPTH = 128


@dataclass(frozen=True)
class Workload:
    name: str
    qps: int
    groups: int
    wqes_per_group: int
    inflight_groups: int
    repeats: int


@dataclass
class Trial:
    pressure: str
    mode: str
    repeat: int
    qps: int
    groups: int
    wqes_per_group: int
    inflight_groups: int
    wqes: int
    elapsed_ms: float
    throughput_mwqe_s: float
    p50_group_us: float
    p99_group_us: float
    cqe_count: int
    cqe_per_wqe: float
    cpu_percent: float
    cpu_ms: float
    cpu_ns_per_wqe: float
    copied_bytes: int
    copy_bandwidth_gb_s: float
    source_reuse_waits: int
    staging_buffer_reuse_waits: int


def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    if len(values) == 1:
        return values[0]
    values = sorted(values)
    position = (len(values) - 1) * p
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return values[lower]
    return values[lower] + (values[upper] - values[lower]) * (position - lower)


def make_workloads(repeats: int, scale: int) -> List[Workload]:
    # Both profiles keep the same payload and signaling rule. Pressure changes
    # the number of active QPs, group size, and outstanding source groups.
    return [
        Workload("low", qps=4, groups=512 * scale, wqes_per_group=128,
                 inflight_groups=1, repeats=repeats),
        Workload("high", qps=16, groups=128 * scale, wqes_per_group=1024,
                 inflight_groups=8, repeats=repeats),
    ]


def run_trial(workload: Workload, mode: str, repeat: int, payload: int,
              signal_period: int, stage_depth: int) -> Trial:
    if mode not in ("GroupFence", "StagingBuffer"):
        raise ValueError(mode)
    if workload.qps <= 0 or workload.groups <= 0 or workload.wqes_per_group <= 0:
        raise ValueError("workload dimensions must be positive")

    total_wqes = workload.groups * workload.wqes_per_group
    # One source group slot is retained for every outstanding group. The source
    # bytes are initialized before timing so initialization is excluded.
    source_slots = max(workload.inflight_groups, 1)
    source_ring = [bytearray(8) for _ in range(source_slots)]

    source_ptr = None
    staging_buffer_ptrs: List[int] = []
    staging_buffer_buffers: List[bytearray] = []
    if mode == "StagingBuffer":
        source = bytearray(payload)
        source[0] = 0x5A
        source_ptr = ctypes.addressof((ctypes.c_ubyte * payload).from_buffer(source))
        for _ in range(workload.qps):
            target = bytearray(payload * stage_depth)
            staging_buffer_buffers.append(target)
            staging_buffer_ptrs.append(ctypes.addressof(
                (ctypes.c_ubyte * len(target)).from_buffer(target)))

    # Per-QP WQE progress is used to count periodic signal points exactly even
    # when a group boundary does not coincide with signal_period.
    qp_progress = [0] * workload.qps
    qp_signaled = [0] * workload.qps
    cqe_count = 0
    copied_bytes = 0
    source_reuse_waits = 0
    staging_buffer_reuse_waits = 0
    group_latencies: List[float] = []
    pending_groups = deque()

    # A single-thread CPU clock avoids short-run process-clock quantization on
    # Windows and reports the CPU occupied by the benchmark thread itself.
    cpu_clock = getattr(time, "thread_time_ns", time.process_time_ns)
    process_start = cpu_clock()
    wall_start = time.perf_counter_ns()

    for group_index in range(workload.groups):
        group_start = time.perf_counter_ns()
        slot = group_index % source_slots
        # A full pending window represents the source ring backpressure that a
        # GroupFence-reference implementation must respect before reusing a slot.
        if mode == "GroupFence" and len(pending_groups) >= source_slots:
            source_reuse_waits += 1
            old_index, old_start = pending_groups.popleft()
            # The old group is retired by its tail CQEs in GroupFence mode. In the
            # StagingBuffer mode the source group was already copied, but completion
            # timing is kept identical for a fair group-latency comparison.
            group_latencies.append((time.perf_counter_ns() - old_start) / 1000.0)
        source_ring[slot][0] = group_index & 0xFF

        for local_wqe in range(workload.wqes_per_group):
            qp = (group_index * workload.wqes_per_group + local_wqe) % workload.qps
            if mode == "StagingBuffer":
                stage_slot = qp_progress[qp] % stage_depth
                # The periodic signal retires a full StagingBuffer ring segment. The
                # benchmark models that ownership rule without a NIC CQ.
                if qp_progress[qp] and stage_slot == 0:
                    staging_buffer_reuse_waits += 1
                destination = staging_buffer_ptrs[qp] + stage_slot * payload
                ctypes.memmove(destination, source_ptr, payload)
                copied_bytes += payload
            qp_progress[qp] += 1
            if mode == "StagingBuffer":
                signal_count = qp_progress[qp] // signal_period
                if signal_count > qp_signaled[qp]:
                    cqe_count += signal_count - qp_signaled[qp]
                    qp_signaled[qp] = signal_count

        pending_groups.append((group_index, group_start))
        # With a group-sized CQE in GroupFence mode, every QP touched by the group
        # has one signaled tail. The current workload touches all QPs.
        if mode == "GroupFence":
            cqe_count += workload.qps

        if len(pending_groups) > workload.inflight_groups:
            _, old_start = pending_groups.popleft()
            group_latencies.append((time.perf_counter_ns() - old_start) / 1000.0)

    # Flush the final outstanding source groups. StagingBuffer also needs a final CQE
    # for a partial signal period on every QP to make ownership explicit.
    while pending_groups:
        _, old_start = pending_groups.popleft()
        group_latencies.append((time.perf_counter_ns() - old_start) / 1000.0)
    if mode == "StagingBuffer":
        for qp in range(workload.qps):
            if qp_progress[qp] > qp_signaled[qp] * signal_period:
                cqe_count += 1

    wall_ns = max(time.perf_counter_ns() - wall_start, 1)
    cpu_ns = max(cpu_clock() - process_start, 0)
    elapsed_s = wall_ns / 1e9
    throughput = total_wqes / elapsed_s / 1e6
    copy_bw = copied_bytes / elapsed_s / 1e9
    cpu_percent = cpu_ns / wall_ns * 100.0

    return Trial(
        pressure=workload.name,
        mode=mode,
        repeat=repeat,
        qps=workload.qps,
        groups=workload.groups,
        wqes_per_group=workload.wqes_per_group,
        inflight_groups=workload.inflight_groups,
        wqes=total_wqes,
        elapsed_ms=wall_ns / 1e6,
        throughput_mwqe_s=throughput,
        p50_group_us=percentile(group_latencies, 0.50),
        p99_group_us=percentile(group_latencies, 0.99),
        cqe_count=cqe_count,
        cqe_per_wqe=cqe_count / total_wqes,
        cpu_percent=cpu_percent,
        cpu_ms=cpu_ns / 1e6,
        cpu_ns_per_wqe=cpu_ns / total_wqes,
        copied_bytes=copied_bytes,
        copy_bandwidth_gb_s=copy_bw,
        source_reuse_waits=source_reuse_waits,
        staging_buffer_reuse_waits=staging_buffer_reuse_waits,
    )


def summarize(trials: Iterable[Trial]) -> List[dict]:
    grouped = {}
    for trial in trials:
        grouped.setdefault((trial.pressure, trial.mode), []).append(trial)
    rows = []
    for (pressure, mode), values in grouped.items():
        def avg(field):
            return statistics.mean(getattr(value, field) for value in values)

        rows.append({
            "pressure": pressure,
            "mode": mode,
            "repeats": len(values),
            "throughput_mwqe_s": avg("throughput_mwqe_s"),
            "p50_group_us": avg("p50_group_us"),
            "p99_group_us": avg("p99_group_us"),
            "cqe_count": int(round(avg("cqe_count"))),
            "cqe_per_wqe": avg("cqe_per_wqe"),
            "cpu_percent": avg("cpu_percent"),
            "cpu_ms": avg("cpu_ms"),
            "cpu_ns_per_wqe": avg("cpu_ns_per_wqe"),
            "copied_bytes": int(round(avg("copied_bytes"))),
            "copy_bandwidth_gb_s": avg("copy_bandwidth_gb_s"),
            "source_reuse_waits": int(round(avg("source_reuse_waits"))),
            "staging_buffer_reuse_waits": int(round(avg("staging_buffer_reuse_waits"))),
        })
    return sorted(rows, key=lambda row: (row["pressure"], row["mode"]))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--payload", type=int, default=DEFAULT_PAYLOAD)
    parser.add_argument("--signal-period", type=int, default=DEFAULT_SIGNAL_PERIOD)
    parser.add_argument("--stage-depth", type=int, default=DEFAULT_STAGE_DEPTH)
    parser.add_argument("--scale", type=int, default=1,
                        help="multiply the group count in both pressure profiles")
    parser.add_argument("--json", type=str, default="")
    args = parser.parse_args()
    if (args.repeats < 1 or args.payload < 1 or args.signal_period < 1 or
            args.stage_depth < 1 or args.scale < 1):
        parser.error("all numeric parameters must be positive")

    trials: List[Trial] = []
    for workload in make_workloads(args.repeats, args.scale):
        for mode in ("GroupFence", "StagingBuffer"):
            for repeat in range(1, workload.repeats + 1):
                trial = run_trial(workload, mode, repeat, args.payload,
                                  args.signal_period, args.stage_depth)
                trials.append(trial)
                print(json.dumps(asdict(trial), sort_keys=True), flush=True)

    output = {
        "metadata": {
            "platform": platform.platform(),
            "python": sys.version.split()[0],
            "pid": os.getpid(),
            "payload_bytes": args.payload,
            "signal_period": args.signal_period,
            "stage_depth": args.stage_depth,
            "measurement": "host software model, no RDMA device",
        },
        "summary": summarize(trials),
        "trials": [asdict(trial) for trial in trials],
    }
    if args.json:
        with open(args.json, "w", encoding="utf-8") as output_file:
            json.dump(output, output_file, indent=2)
    print(json.dumps(output["summary"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
