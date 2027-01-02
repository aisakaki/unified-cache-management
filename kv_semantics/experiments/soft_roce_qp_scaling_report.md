# Soft-RoCE QP scaling benchmark

## Scope

This test keeps the total workload fixed at 64 groups and 4096 WQEs per group,
for 262,144 real SEND WQEs per run. It varies the number of RC QPs over 8, 16,
and 32. Each QP gets an equal contiguous slice of every group. The benchmark
uses the custom WSL2 kernel with `rxe0`, real `ibv_post_send`, and real send and
receive CQ polling.

`GroupFence` signals only the final WQE of each group on every QP. `StagingBuffer` copies
each payload into a per-QP 128-slot ring and signals every local 128-WQE period.
Each result is the mean of three runs.

## Results

| QPs | Mode | Throughput (MWQE/s) | p50 group latency (us) | p99 group latency (us) | Send CQEs | CPU ns/WQE |
|---:|---|---:|---:|---:|---:|---:|
| 8 | GroupFence | 0.1709 | 23,842.4 | 26,079.5 | 512 | 5,847.8 |
| 8 | StagingBuffer | 0.1624 | 25,163.0 | 26,245.5 | 2,048 | 6,153.1 |
| 16 | GroupFence | 0.1703 | 23,934.0 | 25,668.3 | 1,024 | 5,862.6 |
| 16 | StagingBuffer | 0.1585 | 25,843.6 | 27,238.9 | 2,048 | 6,303.8 |
| 32 | GroupFence | 0.1683 | 24,121.0 | 27,142.6 | 2,048 | 5,932.2 |
| 32 | StagingBuffer | 0.1625 | 25,084.1 | 28,212.2 | 2,048 | 6,337.9 |

## Trend

| QPs | StagingBuffer/GroupFence CQE ratio | GroupFence/StagingBuffer throughput ratio | StagingBuffer/GroupFence p50 ratio | StagingBuffer/GroupFence CPU ns/WQE ratio |
|---:|---:|---:|---:|---:|
| 8 | 4.0 | 1.052 | 1.055 | 1.052 |
| 16 | 2.0 | 1.075 | 1.080 | 1.075 |
| 32 | 1.0 | 1.036 | 1.040 | 1.068 |

The CQE trend is deterministic for this workload. Each QP handles 512 local
WQEs per group at 8 QPs, 256 at 16 QPs, and 128 at 32 QPs. StagingBuffer therefore
needs four, two, and one signal periods respectively, while GroupFence always uses
one group-tail CQE per QP.

GroupFence throughput stays close to 0.17 MWQE/s as QPs increase. StagingBuffer is about
5.2% slower at 8 QPs and 7.5% slower at 16 QPs, where its extra signal periods
are visible. At 32 QPs both modes have the same CQE count, and the throughput
gap narrows to 3.6%. StagingBuffer retains the payload-copy cost, which keeps its CPU
cost higher even when CQE counts match.

## Reproduction

```text
g++ -O3 -std=c++17 -Wall -Wextra -Werror \
  soft_roce_multi_qp_bench.cc -o soft_roce_multi_qp_bench -libverbs
rdma link add rxe0 type rxe netdev eth0
./run_soft_roce_qp_scaling.sh soft_roce_qp_scaling_results
```

Raw client and server output is stored in `soft_roce_qp_scaling_results/`.

## Limits

This is a real 8/16/32-QP Soft-RoCE microbenchmark. It does not invoke the full
KVClient provider, private protocol codec, or production scheduler. RXE is a
software transport, so the results show ordering and relative software costs,
not hardware RoCE capacity.
