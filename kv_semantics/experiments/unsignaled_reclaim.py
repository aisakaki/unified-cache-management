# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# SPDX-License-Identifier: MIT
"""Model ring reuse with unsignaled SEND WQEs."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple


WINDOW = 128


@dataclass
class Wqe:
    group: int
    ring_slot: int
    version: int
    signaled: bool = False
    staged_version: Optional[int] = None
    consumed: bool = False
    retired_by_cqe: bool = False


@dataclass
class Qp:
    posted: int = 0
    retired: int = 0
    unsignaled: int = 0
    cqe_count: int = 0
    pending: List[Wqe] = field(default_factory=list)

    def post(self, wqe: Wqe, staging: bool) -> None:
        self.unsignaled += 1
        wqe.signaled = self.unsignaled == WINDOW
        if wqe.signaled:
            self.unsignaled = 0
        if staging:
            wqe.staged_version = wqe.version
        self.pending.append(wqe)
        self.posted += 1


@dataclass
class Result:
    policy: str
    groups: int
    submitted: int
    corrupted: int
    cqe_count: int
    blocked: int
    deadlocked: bool
    copy_bytes: int


class Simulator:
    def __init__(
        self, policy: str, ring_groups: int, qps: int, wqes_per_group: int,
        latency: int, max_ticks: int,
    ) -> None:
        self.policy = policy
        self.ring_groups = ring_groups
        self.qps = [Qp() for _ in range(qps)]
        self.wqes_per_group = wqes_per_group
        self.latency = latency
        self.max_ticks = max_ticks
        self.tick = 0
        self.next_group = 0
        self.versions = [0] * ring_groups
        self.groups: Dict[int, List[Wqe]] = {}
        self.inflight: List[Tuple[int, Qp, Wqe]] = []
        self.corrupted = 0
        self.blocked = 0
        self.copy_bytes = 0

    def _retire(self, qp: Qp, completion: Wqe) -> None:
        qp.cqe_count += 1
        while qp.pending:
            wqe = qp.pending.pop(0)
            qp.retired += 1
            wqe.retired_by_cqe = True
            if wqe is completion:
                break

    def _advance_nic(self) -> bool:
        self.tick += 1
        ready = [item for item in self.inflight if item[0] <= self.tick]
        self.inflight = [item for item in self.inflight if item[0] > self.tick]
        for _, qp, wqe in ready:
            source = wqe.staged_version if self.policy == "staging" else self.versions[wqe.ring_slot]
            if source != wqe.version:
                self.corrupted += 1
            wqe.consumed = True
            if wqe.signaled:
                self._retire(qp, wqe)
        return bool(ready)

    def _safe_to_reuse(self, group: int) -> bool:
        if self.policy in ("unsafe", "staging"):
            return True
        # A fence-only policy is safe only after every WQE in the group has
        # been covered by a signaled completion on its QP.
        records = self.groups.get(group)
        return bool(records) and all(wqe.retired_by_cqe for wqe in records)

    def _submit_group(self, group: int) -> None:
        slot = group % self.ring_groups
        self.versions[slot] = group
        records: List[Wqe] = []
        for index in range(self.wqes_per_group):
            wqe = Wqe(group, slot, group)
            qp = self.qps[(group + index) % len(self.qps)]
            qp.post(wqe, self.policy == "staging")
            records.append(wqe)
            self.inflight.append((self.tick + self.latency, qp, wqe))
            if self.policy == "staging":
                self.copy_bytes += 4160
        self.groups[group] = records

    def run(self, groups: int) -> Result:
        while self.next_group < groups and self.tick < self.max_ticks:
            old_group = self.next_group - self.ring_groups
            if self.next_group >= self.ring_groups and not self._safe_to_reuse(old_group):
                self.blocked += 1
                self._advance_nic()
                continue
            self._submit_group(self.next_group)
            self.next_group += 1
            self._advance_nic()
        while self.inflight and self.tick < self.max_ticks:
            self._advance_nic()
        return Result(
            self.policy,
            groups,
            self.next_group,
            self.corrupted,
            sum(qp.cqe_count for qp in self.qps),
            self.blocked,
            self.next_group < groups,
            self.copy_bytes,
        )


def run_case(name: str, groups: int, ring_groups: int, qps: int, wqes: int, latency: int) -> None:
    print(name)
    for policy in ("unsafe", "fence", "staging"):
        result = Simulator(policy, ring_groups, qps, wqes, latency, max_ticks=20000).run(groups)
        print(
            f"  {policy:7s} submitted={result.submitted:4d} corrupted={result.corrupted:4d} "
            f"cqe={result.cqe_count:4d} blocked={result.blocked:5d} "
            f"deadlocked={int(result.deadlocked)} copy={result.copy_bytes // 1024:6d}KiB"
        )


def main() -> None:
    run_case("low pressure, one WQE per group", 1000, 3, 1, 1, 4)
    run_case("mixed QPs, one WQE per group", 1000, 6, 4, 1, 8)
    run_case("high pressure, 128 WQEs per group", 64, 6, 4, 128, 1)


if __name__ == "__main__":
    main()
