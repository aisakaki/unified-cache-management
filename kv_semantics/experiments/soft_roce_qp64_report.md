# 64-QP Soft-RoCE benchmark

## Workload

The 64-QP run keeps the same fixed load as the 8/16/32-QP scaling test. Each
run sends 64 groups with 4096 WQEs per group, for 262,144 real 4160-byte SEND
WQEs. Every QP handles 64 WQEs per group. Each mode was repeated three times
on the real `rxe0` RC device.

At 64 QPs, both GroupFence and StagingBuffer have one signal period per QP per group.
The two modes therefore have the same CQE count. The remaining difference is
the StagingBuffer payload copy.

## Results

| Mode | QPs | Throughput (MWQE/s) | p50 group latency (us) | p99 group latency (us) | Send CQEs | CPU ns/WQE |
|---|---:|---:|---:|---:|---:|---:|
| GroupFence | 64 | 0.1656 | 24,220.4 | 32,971.8 | 4096 | 6036.1 |
| StagingBuffer | 64 | 0.1574 | 25,815.6 | 30,799.6 | 4096 | 6343.9 |

GroupFence throughput was 1.052 times StagingBuffer throughput. StagingBuffer p50 latency was
1.066 times GroupFence and CPU cost per WQE was 1.051 times GroupFence. The p99 values
were noisy on RXE and do not show a stable ordering in this three-run sample.

## QP scaling interpretation

Combining this result with the previous fixed-load runs gives the following
trend for the GroupFence path:

| QPs | GroupFence throughput (MWQE/s) | GroupFence Send CQEs | StagingBuffer/GroupFence CQE ratio | GroupFence/StagingBuffer throughput ratio |
|---:|---:|---:|---:|---:|
| 8 | 0.1709 | 512 | 4.0 | 1.052 |
| 16 | 0.1703 | 1024 | 2.0 | 1.075 |
| 32 | 0.1683 | 2048 | 1.0 | 1.036 |
| 64 | 0.1656 | 4096 | 1.0 | 1.052 |

The first visible throughput bend is between 32 and 64 QPs, where GroupFence drops
from about 0.1683 to 0.1656 MWQE/s. This is a small 1.6% change and is within
the RXE scheduling noise seen across repeats. There is no sharp CQE-driven
collapse in this range. GroupFence CQE count grows linearly with QP count, while
StagingBuffer reaches the same CQE count at 32 and 64 QPs for this group size.

## Limits

The test is a real 64-QP Soft-RoCE verbs benchmark. It still does not invoke
the full KVClient provider or production scheduler, and RXE is a software
transport. The 64-QP result therefore shows that this host has not reached a
clear CQE or QP scheduling cliff yet. Hardware RoCE validation is still needed
for production capacity limits.
