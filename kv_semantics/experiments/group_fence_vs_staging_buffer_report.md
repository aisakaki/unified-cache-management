# GroupFence and StagingBuffer lifecycle benchmark

## Scope

This experiment compares two CPU-side ways to keep the source buffer alive after SQ doorbell.

* `GroupFence` keeps each WQE pointed at the original group buffer. Every group emits one signaled tail CQE on every QP that the group touched. The source group is reusable after those tail CQEs retire.
* `StagingBuffer` copies each 4160-byte payload into a provider-owned per-QP ring. CQEs are emitted every 128 WQEs per QP, with a final CQE for a partial period. The original source group can be reused after the copy.

The benchmark is on an isolated experiment branch. It does not modify or push the formal KVClient branches.

## Workloads

The low-pressure profile uses 4 QPs, 2048 groups, 128 WQEs per group, and one group in flight. The high-pressure profile uses 16 QPs, 512 groups, 1024 WQEs per group, and eight groups in flight. Both profiles use a 4160-byte payload, a 128-WQE StagingBuffer signal period, and a 128-slot StagingBuffer ring.

Each profile was run three times. The table reports the mean. Latency is group completion latency in the host model. CPU occupancy is the benchmark thread CPU time divided by wall time. Copy bandwidth is the observed StagingBuffer copy traffic divided by wall time. GroupFence mode has no copy traffic by design.

## Results

| Pressure | Mode | Throughput (MWQE/s) | p50 group latency (us) | p99 group latency (us) | CQEs | CQE/WQE | CPU occupancy | CPU ns/WQE | Copy bandwidth (GB/s) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Low | GroupFence | 12.54 | 10.00 | 13.17 | 8192 | 0.03125 | 99.6% | 79.5 | 0 |
| Low | StagingBuffer | 1.97 | 126.17 | 194.67 | 2048 | 0.0078125 | 97.7% | 496.7 | 8.19 |
| High | GroupFence | 12.76 | 639.70 | 757.16 | 8192 | 0.015625 | 101.4% | 79.5 | 0 |
| High | StagingBuffer | 1.86 | 4892.55 | 5516.52 | 4096 | 0.0078125 | 98.1% | 526.5 | 7.75 |

The GroupFence path delivered 6.38 times the low-pressure throughput and 6.85 times the high-pressure throughput in this host model. Its CPU cost per WQE was about 6.25 to 6.63 times lower because it avoids the 4160-byte StagingBuffer copy. The StagingBuffer path reduced CQE count by 4 times in the low profile and 2 times in the high profile because the GroupFence path pays one tail CQE per touched QP per group.

## Reproduction

From the experiment worktree run:

```text
python kv_semantics/experiments/group_fence_vs_staging_buffer_bench.py --repeats 3 --scale 4 --json kv_semantics/experiments/group_fence_vs_staging_buffer_results.json
```

The benchmark also prints one JSON record per trial. `python -m py_compile kv_semantics/experiments/group_fence_vs_staging_buffer_bench.py` was run successfully.

## Interpretation and limits

The result supports the expected CPU tradeoff. GroupFence references avoid the extra H2H copy and have lower host CPU cost, while QP-tail signaling increases CQE work. StagingBuffer pays the copy and has materially higher group latency in this software model, while its periodic signaling reduces CQE count.

This is a host-side software benchmark. It does not use libibverbs, an RXE device, a real NIC, or a device memory backend. It therefore does not measure PCIe or RDMA transport latency, NIC CQE processing cost, or hardware DRAM bandwidth. The reported StagingBuffer bandwidth is measured copy traffic from the benchmark. Hardware validation remains necessary before choosing a production path.
