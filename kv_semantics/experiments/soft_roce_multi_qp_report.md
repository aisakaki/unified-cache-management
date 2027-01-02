# Multi-QP Soft-RoCE lifetime benchmark

## Scope

This benchmark extends the real verbs test to four RC QPs. Each QP has its own
QP state and receives a separate portion of every group. The QPs share a send
CQ and a receive CQ, matching the shared polling shape used by the provider.

* `GroupFence` posts WQEs that reference the original registered source payloads.
  The final WQE on each QP is signaled for each group. The group source is
  reused only after all four QP-tail CQEs have been observed.
* `StagingBuffer` copies each QP's payloads into its own 128-slot registered StagingBuffer
  ring. Each 128-WQE batch on each QP ends with a signaled WQE. The next batch
  reuses those slots only after all QP CQEs for the previous batch arrive.

This is a real Soft-RoCE test using `rxe0`, real `ibv_post_send`, and real
`ibv_poll_cq`. It does not use the earlier host-only model.

## Workloads

The low profile uses 4 QPs, 128 groups, and 128 WQEs per group. Each QP handles
32 WQEs per group, so both modes produce one CQE per QP per group.

The high profile uses 4 QPs, 64 groups, and 1024 WQEs per group. Each QP handles
256 WQEs per group. GroupFence therefore produces one CQE per QP per group, while
StagingBuffer produces two CQEs per QP per group because the local stream crosses two
128-WQE signal periods.

Each profile was repeated three times. The payload is 4160 bytes and the receive
depth is 512 per QP.

## Results

The values below are means over the three runs. CQE counts are real client send
CQEs returned by `ibv_poll_cq`. CPU cost is client process CPU time per WQE.

| Pressure | Mode | QPs | WQEs | Throughput (MWQE/s) | p50 group latency (us) | p99 group latency (us) | Send CQEs | CPU ns/WQE | Copied bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Low | GroupFence | 4 | 16,384 | 0.1747 | 709.4 | 959.1 | 512 | 5,774.6 | 0 |
| Low | StagingBuffer | 4 | 16,384 | 0.1694 | 721.1 | 1,032.0 | 512 | 5,898.6 | 65.0 MiB |
| High | GroupFence | 4 | 65,536 | 0.1719 | 5,929.9 | 6,640.0 | 256 | 5,830.9 | 0 |
| High | StagingBuffer | 4 | 65,536 | 0.1698 | 6,012.7 | 6,559.4 | 512 | 5,897.7 | 260.35 MiB |

In the low profile, GroupFence throughput was 1.031 times StagingBuffer throughput. GroupFence
p50 latency was 1.6% lower, p99 latency was 7.1% lower, and CPU cost per WQE
was 2.1% lower. CQE counts were equal because the local stream did not exceed
one 128-WQE period.

In the high profile, GroupFence throughput was 1.012 times StagingBuffer throughput. Its
p50 latency was 1.4% lower and CPU cost per WQE was 1.1% lower. GroupFence used 256
send CQEs and StagingBuffer used 512, exactly matching the expected two-to-one CQE
ratio for two local signal periods per QP per group.

## Reproduction

Build the benchmark with Linux verbs:

```text
g++ -O3 -std=c++17 -Wall -Wextra -Werror \
  soft_roce_multi_qp_bench.cc -o soft_roce_multi_qp_bench -libverbs
```

Create RXE and run the three-repeat test:

```text
rdma link add rxe0 type rxe netdev eth0
./run_soft_roce_multi_qp_bench.sh soft_roce_multi_qp_results
```

The raw client and server output is kept under `soft_roce_multi_qp_results/`.

## Interpretation and limits

The multi-QP run confirms the ordering rule under real CQEs. GroupFence can keep
one tail CQE per QP per group, while StagingBuffer pays a CQE at each local 128-WQE
reuse boundary. The throughput gap is small on this WSL RXE setup because the
software transport and receive polling dominate the client-side copy cost.

This remains a four-QP microbenchmark. It does not invoke the full KVClient
provider, private KV codec, or the production scheduler. Hardware RoCE and a
larger QP count are still required before using the numbers as a production
capacity estimate.
