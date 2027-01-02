# Soft-RoCE GroupFence and StagingBuffer benchmark

## Environment

The benchmark ran against a real RXE verbs device inside Ubuntu 22.04 on WSL2.
The stock WSL kernel did not enable RDMA, so a private WSL kernel was built from
the WSL 5.15.167.4 source line with `CONFIG_INFINIBAND=y`,
`CONFIG_INFINIBAND_USER_ACCESS=y`, and `CONFIG_RDMA_RXE=y`. The kernel reports
`5.15.167.4-microsoft-standard-WSL2+`.

The device was created with:

```text
rdma link add rxe0 type rxe netdev eth0
```

`ibv_devinfo` reported `rxe0` as an active Ethernet-link-layer device and
`/dev/infiniband/uverbs0` was present. The standard `ibv_rc_pingpong` example
also completed a 1000-iteration loopback exchange before the benchmark ran.

## What was measured

The benchmark uses one real RC QP and a real send CQ and receive CQ. The client
posts 4160-byte SEND WQEs and the server continuously polls receive CQEs and
reposts receive buffers.

* `GroupFence` references one registered source payload per WQE. Only the final WQE
  of each group has `IBV_SEND_SIGNALED`. The group source buffer is reused after
  that real send CQE is observed.
* `StagingBuffer` copies each source payload into a registered 128-slot StagingBuffer ring.
  Every 128th WQE is signaled and the StagingBuffer segment is reused after that real
  send CQE is observed.

The low profile uses 128 groups with 128 WQEs per group. The high profile uses
64 groups with 1024 WQEs per group. Each profile was repeated three times.

## Results

The values below are means over the three runs. CQE counts are actual send CQEs
returned by `ibv_poll_cq`, not modeled counts. CPU cost is the client process
CPU time per WQE. The WSL CPU percentage is reported for completeness, but the
per-WQE value is more stable on this host.

| Pressure | Mode | WQEs | Throughput (MWQE/s) | p50 group latency (us) | p99 group latency (us) | Send CQEs | CPU ns/WQE | Copied bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Low | GroupFence | 16,384 | 0.1942 | 642.1 | 881.0 | 128 | 5,617.2 | 0 |
| Low | StagingBuffer | 16,384 | 0.1936 | 647.1 | 868.2 | 128 | 5,611.9 | 68.16 MiB |
| High | GroupFence | 65,536 | 0.1934 | 5,233.8 | 5,988.1 | 64 | 5,636.8 | 0 |
| High | StagingBuffer | 65,536 | 0.1891 | 5,367.3 | 6,194.0 | 512 | 5,761.6 | 260.35 MiB |

In the high profile, GroupFence throughput was 1.023 times StagingBuffer throughput. The
StagingBuffer p50 and p99 group latency were 1.026 and 1.034 times GroupFence. StagingBuffer
used eight times as many send CQEs because each 1024-WQE group contains eight
128-WQE signaling periods, while GroupFence uses one tail CQE for the group.

The low profile deliberately uses a 128-WQE group, so both modes produce one
send CQE per group. Its near-equal result shows that when CQE cadence is the
same, the RXE transport and receive-side polling dominate the 4160-byte copy
cost at this load.

## Reproduction

Build the benchmark with the Linux verbs headers and library:

```text
g++ -O3 -std=c++17 -Wall -Wextra -Werror \
  soft_roce_lifetime_bench.cc -o soft_roce_lifetime_bench -libverbs
```

Create RXE and run the repeated test:

```text
rdma link add rxe0 type rxe netdev eth0
./run_soft_roce_lifetime_bench.sh soft_roce_results
```

The raw client and server output is kept under `soft_roce_results/`.

## Scope and limitations

This is a real Soft-RoCE verbs test, rather than a software-only model. It is
still a one-QP microbenchmark and does not exercise the full KVClient provider,
private KV wire codec, or multi-QP scheduler. RXE is also a software transport,
so these numbers do not predict hardware RoCE throughput. The result validates
the real CQE and buffer-reuse ordering and gives a transport-level comparison
before a multi-QP hardware run.
