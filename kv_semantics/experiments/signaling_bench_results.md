# Signaling Cadence Experiment

## Scope

This experiment compares per-WQE signaling with one signaled WQE every 128
WQEs for the CPU RoCE and AIV RoCE control paths. It is an isolated software
experiment and does not modify the production branches or claim hardware
throughput.

## Parameters

- SQ and CQ depth: 128
- Signaling periods: 1 and 128 WQEs
- Total modeled traffic: 1,000,000 WQEs
- Maximum in-flight WQEs: 8192
- SGEGroup capacity: 1024 SGE entries
- SGE size: 4168 bytes, including the 4160-byte command image
- CQE memory estimate: 64 bytes per entry
- CPU CQ fetch capacity: 16 CQEs
- AIV CQ processing: one `PollSend` per CQE in the current implementation

## Resource results

The 8192-WQE SendBuffer occupies 32.564 MiB. The CQ ring allocation remains
128 entries per QP in both signaling modes.

| Path | Signaling | CQEs per 1M WQE | Additional staging |
| --- | --- | ---: | ---: |
| CPU | Every WQE | 1,000,000 | 0 in the direct-source model |
| CPU | 1/128 | About 7,813 | 0.508 MiB per QP in the staging model |
| AIV | Every WQE | 1,000,000 | 0 in the direct-source model |
| AIV | 1/128 | About 7,813 | 0.508 MiB per QP in the current staging fix |

The current CPU implementation already owns a shared `SendBlock` pool. The
zero-staging CPU row describes the Feat2.2 direct-source alternative and does
not describe the current implementation PR unchanged.

## CQE and polling results

For 32 QPs and 1,000,000 WQEs:

| Path | Signaling | CQEs | CQ fetch operations |
| --- | --- | ---: | ---: |
| CPU | Every WQE | 1,000,000 | About 62,528 `ibv_poll_cq` fetches |
| CPU | 1/128 | About 7,840 | About 512 fetches |
| AIV | Every WQE | 1,000,000 | 1,000,000 `PollSend` operations |
| AIV | 1/128 | About 7,840 | About 7,840 operations |

## Reclaim latency model

The model measures completion-fence distance in WQEs, not network latency.

- Every-WQE signaling can confirm each WQE immediately when the CQ is drained.
- 1/128 signaling has an average fence distance of 63.5 WQEs and a maximum
  distance of 127 WQEs.

## Host control-loop benchmark

The benchmark was compiled with `-O3 -Wall -Wextra -Werror -std=c++17` and
run three times. It models completion handling only and does not use a real
NIC, RXE device, CANN runtime or AIV hardware.

| Path | Every-WQE range | 1/128 range |
| --- | ---: | ---: |
| CPU control loop | 26.8–32.4M WQE/s | 174.8–175.6M WQE/s |
| AIV `PollSend` model | 1.83–1.87M WQE/s | 155–176M WQE/s |

The AIV result reflects the current one-CQE-per-`PollSend` software model. It
must not be treated as a real AIV performance result.

## Interpretation

Every-WQE signaling can remove the separate staging area if the producer ring
is held until each CQE confirms safe reuse. With the current 128-entry CQ
allocation, this does not by itself increase CQ memory. It does increase CQE
generation and completion processing by roughly 128 times.

The current 1/128 policy keeps CQE and polling work low. AIV staging adds about
0.508 MiB per QP, but preserves immediate ring-head reuse without adding CQEs.
The software experiment does not justify replacing the current policy. Real
CPU RoCE and AIV hardware measurements remain required for final tuning.

## Reproduction

```text
python kv_semantics/experiments/signaling_bench.py
g++ -O3 -Wall -Wextra -Werror -std=c++17 \
    kv_semantics/experiments/signaling_control_bench.cc \
    -o signaling_control_bench
./signaling_control_bench
```
