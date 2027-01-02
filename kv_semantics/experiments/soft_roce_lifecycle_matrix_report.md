# Soft-RoCE lifecycle comparison matrix

## Purpose

The benchmark compares two ways to keep the source payload alive after an SQ
doorbell.

* `GroupFence` references the original registered payload and signals the last
  WQE of each group on every QP. The source region is reusable after the group
  tail CQE is observed.
* `StagingBuffer` copies each payload into a registered per-QP ring. It signals
  every 128th WQE on that QP, with a final partial-period CQE. Its cursor and
  signal period continue across group boundaries.

The second rule is important. A group boundary does not force a CQE in the
`StagingBuffer` case. This matches the rolling per-QP 128-WQE behavior being
tested instead of the earlier conservative model that signaled every group.

## Test environment and command

The test used a real `rxe0` device, real `ibv_post_send`, and real
`ibv_poll_cq` in Ubuntu 22.04 on WSL2. It is a transport-level Soft-RoCE test,
not a full KVClient provider test.

```text
g++ -O3 -std=c++17 -Wall -Wextra -Werror \
  soft_roce_multi_qp_bench.cc -o soft_roce_multi_qp_bench -libverbs
REPEATS=3 ./run_soft_roce_lifecycle_matrix.sh soft_roce_lifecycle_matrix_results
```

Every matrix point was run three times. The report uses the arithmetic mean of
the three client results. CQE counts are the values returned by
`ibv_poll_cq`, not calculated estimates.

## Matrix design

The matrix is intended to make the two mechanisms diverge in separate ways.

| Case | QPs | Groups | WQEs/group | Local WQEs/group/QP | What it isolates |
| --- | ---: | ---: | ---: | ---: | --- |
| Group below period | 4 | 64 | 128 | 32 | Group boundary is more frequent than the 128-WQE signal period |
| Group equals period | 4 | 64 | 512 | 128 | Both mechanisms have the same CQE cadence, so copy cost is exposed |
| Group above period | 4 | 64 | 1024 | 256 | StagingBuffer crosses two signal periods inside each group |
| QP scaling | 1, 4, 16, 64 | 64 | 1024 | 65536/QP | GroupFence CQEs scale with QPs while StagingBuffer CQEs scale with WQEs |
| Pressure | 4 | 8 or 64 | 1024 | 256 | Same per-group shape at low and high outstanding-group counts |

For a QP, the expected CQE counts are

```text
GroupFence     = groups
StagingBuffer  = ceil(groups * local_wqes_per_group / 128)
```

The total is multiplied by the number of QPs. This gives a deterministic check
that the test is exercising the intended lifecycle policy.

## Results

### Group-size boundary, four QPs

| Case | Mode | Throughput (MWQE/s) | p50 group latency (us) | p99 group latency (us) | CQEs | CPU ns/WQE | Copied bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Below 128 | GroupFence | 0.191487 | 641.00 | 1185.08 | 256 | 5681.65 | 0 |
| Below 128 | StagingBuffer | 0.183963 | 669.84 | 1195.11 | 64 | 5931.98 | 34,078,720 |
| Equal to 128 | GroupFence | 0.194524 | 2593.03 | 3253.23 | 256 | 5586.33 | 0 |
| Equal to 128 | StagingBuffer | 0.188758 | 2677.58 | 3240.43 | 256 | 5777.59 | 136,314,880 |
| Above 128 | GroupFence | 0.195066 | 5237.24 | 5516.70 | 256 | 5584.82 | 0 |
| Above 128 | StagingBuffer | 0.190131 | 5331.51 | 6218.31 | 512 | 5725.46 | 272,629,760 |

The equal-period row is the cleanest copy-cost comparison because the CQE
counts are identical. The above-period row adds the extra StagingBuffer CQEs.
The below-period row shows that StagingBuffer can have fewer CQEs when several
small groups fit inside one 128-WQE period, but it still pays the payload copy.

### QP scaling with fixed total work

| QPs | Mode | Throughput (MWQE/s) | p50 group latency (us) | CQEs | CPU ns/WQE |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | GroupFence | 0.198634 | 5124.46 | 64 | 5486.28 |
| 1 | StagingBuffer | 0.195444 | 5216.31 | 512 | 5581.76 |
| 4 | GroupFence | 0.193145 | 5273.54 | 256 | 5641.51 |
| 4 | StagingBuffer | 0.190733 | 5338.74 | 512 | 5709.88 |
| 16 | GroupFence | 0.188982 | 5307.95 | 1024 | 5770.06 |
| 16 | StagingBuffer | 0.180872 | 5576.59 | 512 | 6026.75 |
| 64 | GroupFence | 0.177147 | 5414.33 | 4096 | 6157.60 |
| 64 | StagingBuffer | 0.170163 | 5775.82 | 512 | 6411.74 |

This is the important crossover. At one and four QPs, GroupFence produces
fewer CQEs. At sixteen and sixty-four QPs, GroupFence produces more CQEs because
the fixed group count is multiplied by QPs, while the fixed total WQE count
keeps StagingBuffer near 512 CQEs. Even in those rows GroupFence remains faster
in this RXE run because it avoids the payload copy. Therefore CQE count alone
does not select the better policy.

### Pressure with four QPs and 1024 WQEs/group

| Groups | Mode | Throughput (MWQE/s) | p50 group latency (us) | CQEs | CPU ns/WQE |
| ---: | --- | ---: | ---: | ---: | ---: |
| 8 | GroupFence | 0.189005 | 5351.28 | 32 | 5773.19 |
| 8 | StagingBuffer | 0.188258 | 5388.24 | 64 | 5796.57 |
| 64 | GroupFence | 0.193973 | 5248.32 | 256 | 5616.17 |
| 64 | StagingBuffer | 0.187335 | 5429.73 | 512 | 5804.05 |

At only eight groups, the throughput difference is within the noise of this
software transport. At sixty-four groups, the repeated copy and extra signal
periods become visible. This is why the pressure test must keep the group shape
constant while changing the number of groups.

### 1024-QP SGEGroup extreme

This additional smoke test models one SGEGroup containing one WQE on each of
1024 QPs. It uses eight groups, `wqes-per-group=1024`, and `rx-depth=128`, so
each QP has eight WQEs over the whole run. It completed on the same real RXE
device.

| Mode | Throughput (MWQE/s) | p50 group latency (us) | p99 group latency (us) | CQEs | CPU ns/WQE | Copied bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| GroupFence | 0.133755 | 7589.30 | 8474.66 | 8192 | 7476.60 | 0 |
| StagingBuffer | 0.119597 | 8449.90 | 9159.64 | 1024 | 8361.79 | 34,078,720 |

Here GroupFence produces 1024 CQEs per SGEGroup, exactly one signaled tail per
QP. StagingBuffer produces only one final CQE per QP because no QP reaches the
128-WQE period. GroupFence is nevertheless about 11.8% faster in this run,
because the StagingBuffer path copies every payload. This is a useful extreme
case because it demonstrates that fewer CQEs do not automatically imply lower
end-to-end cost.

The 1024-QP run is a transport stress case. The current KVClient configuration
still limits a single connection to 256 DataQPs, so production would reach this
aggregate QP count through multiple connections unless that interface limit is
changed.

## Recommended test case for future comparisons

Use the three-row boundary test first, then the fixed-total-work QP sweep.
Report all of throughput, p50/p99 group latency, CQE count, CPU ns/WQE, copied
bytes, and memory footprint. The boundary test answers whether the group size
crosses the 128-WQE lifecycle boundary. The QP sweep answers whether CQE growth
or payload-copy cost dominates as parallelism increases. A single workload
cannot answer both questions because the CQE ordering reverses between the low
and high-QP rows.

## Limitations

RXE executes the data path in software, so absolute throughput and CPU values
are not hardware RoCE estimates. The test does validate real CQE production,
polling, WQE ordering, and source-buffer reuse ordering. Hardware RoCE and the
full KVClient provider remain separate validation steps.
