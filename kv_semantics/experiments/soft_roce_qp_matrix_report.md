# Soft-RoCE QP and SGEGroup lifecycle matrix

## Test conditions

The measurements use a real `rxe0` device in Ubuntu 22.04 on WSL2. The client
and server use real `ibv_post_send` and `ibv_poll_cq` calls. This is a
transport-level test and does not invoke the full KVClient scheduler or private
KV protocol.

| Item | Condition |
| --- | --- |
| Payload | 4160 bytes per WQE |
| Receive depth | 128 per QP |
| Signal period | 128 WQEs per QP for `StagingBuffer` |
| `GroupFence` | One signaled tail WQE per QP in every SGEGroup |
| `StagingBuffer` | Registered per-QP ring, rolling cursor across groups, one CQE every 128 WQEs per QP plus the final tail |
| Low pressure | 8 SGEGroups |
| High pressure | 64 SGEGroups |
| Repetitions | 3 per matrix point, arithmetic mean reported |
| Metrics | Throughput, p50/p99 group latency, send CQE count, client CPU ns/WQE, copied bytes |

The two matrices separate QP fan-out from SGEGroup density.

1. **QP scaling matrix** uses one WQE per QP per SGEGroup and tests 1, 4, 16,
   64, and 256 QPs under low and high pressure.
2. **SGEGroup dispersion matrix** fixes the QP count at 64 and varies the WQEs
   contributed by each QP to one SGEGroup. It tests 1, 32, and 128 WQEs/QP
   under low and high pressure.

For a completed group shape, the expected CQE counts are

```text
GroupFence    = QPs × groups
StagingBuffer = QPs × ceil(groups × local_wqes_per_qp / 128)
```

The raw client and server outputs are stored under
`soft_roce_qp_matrix_pr_stable_results/`.

## QP scaling results

Each row has one WQE per QP per group. Throughput is MWQE/s, latency is in
microseconds, and CPU is client CPU ns/WQE.

### Low pressure, 8 SGEGroups

| QPs | GroupFence throughput | StagingBuffer throughput | GroupFence p50 | StagingBuffer p50 | GroupFence p99 | StagingBuffer p99 | GroupFence CQE | StagingBuffer CQE | GroupFence CPU | StagingBuffer CPU |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.139903 | 0.089130 | 5.61 | 5.74 | 16.78 | 48.57 | 8 | 1 | 7858.33 | 12829.17 |
| 4 | 0.155525 | 0.129196 | 22.27 | 23.21 | 48.04 | 79.25 | 32 | 4 | 7040.63 | 8472.92 |
| 16 | 0.117905 | 0.128539 | 100.00 | 94.55 | 388.94 | 393.69 | 128 | 16 | 9555.46 | 9326.30 |
| 64 | 0.141303 | 0.132848 | 376.10 | 434.27 | 953.39 | 774.70 | 512 | 64 | 7787.63 | 8320.90 |
| 256 | 0.141320 | 0.124599 | 1684.94 | 1994.32 | 2722.34 | 2625.81 | 2048 | 256 | 7750.98 | 8822.84 |

### High pressure, 64 SGEGroups

| QPs | GroupFence throughput | StagingBuffer throughput | GroupFence p50 | StagingBuffer p50 | GroupFence p99 | StagingBuffer p99 | GroupFence CQE | StagingBuffer CQE | GroupFence CPU | StagingBuffer CPU |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.167076 | 0.152884 | 5.55 | 5.44 | 17.09 | 30.35 | 64 | 1 | 6553.65 | 7158.86 |
| 4 | 0.152905 | 0.159623 | 22.85 | 23.53 | 93.62 | 56.74 | 256 | 4 | 7429.69 | 6847.79 |
| 16 | 0.168349 | 0.162432 | 89.54 | 94.01 | 172.67 | 147.71 | 1024 | 16 | 6482.85 | 6719.92 |
| 64 | 0.162734 | 0.152711 | 383.82 | 396.33 | 564.19 | 725.03 | 4096 | 64 | 6705.75 | 7154.65 |
| 256 | 0.141389 | 0.129166 | 1687.12 | 1923.00 | 4521.26 | 2835.60 | 16384 | 256 | 7800.28 | 8539.12 |

## SGEGroup dispersion results

The QP count is fixed at 64. `local WQEs/QP` is the number of WQEs that one
QP contributes to one SGEGroup.

| Pressure | Local WQEs/QP | GroupFence throughput | StagingBuffer throughput | GroupFence p50 | StagingBuffer p50 | GroupFence p99 | StagingBuffer p99 | GroupFence CQE | StagingBuffer CQE | GroupFence CPU | StagingBuffer CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Low | 1 | 0.143513 | 0.142723 | 385.82 | 395.20 | 821.21 | 708.50 | 512 | 64 | 7634.90 | 7706.32 |
| Low | 32 | 0.175190 | 0.167421 | 11679.33 | 12240.93 | 12199.97 | 12575.97 | 512 | 128 | 6225.60 | 6518.26 |
| Low | 128 | 0.183362 | 0.169583 | 44648.80 | 48212.77 | 45682.00 | 49540.80 | 512 | 512 | 5929.42 | 6429.27 |
| High | 1 | 0.157881 | 0.154485 | 379.89 | 401.39 | 1074.76 | 624.72 | 4096 | 64 | 6943.47 | 7063.22 |
| High | 32 | 0.174999 | 0.163075 | 11597.30 | 12315.60 | 13156.80 | 15225.33 | 4096 | 1024 | 6232.56 | 6688.21 |
| High | 128 | 0.181750 | 0.167274 | 44988.37 | 48227.97 | 47433.63 | 57431.23 | 4096 | 4096 | 5997.86 | 6517.00 |

## Analysis

### Low pressure

At eight groups, absolute work is small and startup, polling, and RXE scheduling
noise are significant. The sparse one-WQE/QP case has a large CQE difference,
but the throughput gap is small at 64 QP because StagingBuffer reduces CQEs from
512 to 64 and partly offsets its copy cost. At 16 QP the two results are within
the noise and StagingBuffer is slightly faster in this run. This is not evidence
of a general advantage, so low-pressure conclusions should use repeated values
and should not rely on a single short run.

### High pressure

With 64 groups, GroupFence produces one CQE per QP per group. StagingBuffer
keeps the 128-WQE cadence and produces far fewer CQEs when each QP contributes
only one WQE per group. Even so, GroupFence is faster at 1, 16, 64, and 256 QP
in this run because it avoids copying every payload. The 4-QP result is close
enough that RXE scheduling noise changes the winner. At 256 QP, GroupFence is
about 9.5% faster and uses about 8.7% less CPU time per WQE.

### SGEGroup dispersion

Increasing local WQEs per QP changes which cost dominates.

* At one WQE/QP/group, StagingBuffer has 8x fewer CQEs in both pressure levels.
  The throughput difference is small at low pressure and grows at high pressure.
* At 32 WQEs/QP/group, GroupFence still has 4x more CQEs, but its throughput is
  about 4.6% higher at low pressure and 7.3% higher at high pressure. The copy
  cost now outweighs the CQE reduction.
* At 128 WQEs/QP/group, both modes produce the same CQE count. GroupFence is
  about 8.1% faster at low pressure and 8.7% faster at high pressure. This is
  the cleanest comparison of the payload-copy cost because CQE cadence is equal.

### Two lifecycle modes

GroupFence trades CQE growth for direct use of the original registered payload.
Its CQE count grows as `QPs × groups`, which is the pressure point for a very
large, highly dispersed SGEGroup. StagingBuffer trades a registered copy for a
rolling 128-WQE CQE cadence. It can greatly reduce CQE count when each QP
contributes only a few WQEs per group, but it pays a copy for every WQE and
uses additional registered memory.

The data shows that CQE count by itself is not a selection rule. The best test
must include both a sparse group and a 128-WQE-per-QP group. The sparse case
measures the CQE reduction, while the aligned case isolates the copy cost.

## 1024-QP boundary

A separate 1024-QP smoke test with eight groups and one WQE/QP/group completed
once on the same host:

| Mode | Throughput (MWQE/s) | p50 (us) | p99 (us) | CQE | CPU ns/WQE | Copied bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| GroupFence | 0.133755 | 7589.30 | 8474.66 | 8192 | 7476.60 | 0 |
| StagingBuffer | 0.119597 | 8449.90 | 9159.64 | 1024 | 8361.79 | 34,078,720 |

This confirms the SGEGroup arithmetic: one GroupFence tail CQE per QP gives
1024 CQEs per group. Repeated 1024-QP runs on this local RXE setup sometimes
reported a receive CQE error, so the 1024-QP numbers are a boundary smoke result,
not part of the three-repeat averages above. The stable repeated matrix therefore
uses 256 QP as the highest comparable host result.

## Validation notes

The benchmark polling helper was corrected to request no more than the number
of CQEs still expected. At high QP counts, polling a batch larger than the
current per-QP expectation could consume another QP's CQE and make the test
wait forever. This was a test-harness accounting bug and does not change the
formal KVClient branch.

RXE is a software transport. These numbers are useful for comparing lifecycle
costs and CQE behavior, but they are not hardware RoCE capacity estimates.
