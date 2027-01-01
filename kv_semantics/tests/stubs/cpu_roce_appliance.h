// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#pragma once

#include <atomic>
#include <climits>
#include <cstdint>
#include <memory>

namespace kvclient::cpu_roce {

// A loopback disk peer and a process-local replacement for the verbs device.
// All SDK, provider, batching, timeout and completion code stays in the test.
class CpuRoceAppliance final {
public:
    enum class Fault {
        None,
        Busy,
        RejectPost,
        RejectTail,
        FailedCompletion,
        FlushCompletion,
        FailedChain,
        Stall,
        HoldReply
    };

    explicit CpuRoceAppliance(std::uint16_t ioqDepth = 256);
    ~CpuRoceAppliance();

    std::uint16_t Port() const;
    void ReleaseReply();
    void ReleaseAbortAck();

    std::atomic<Fault> next{Fault::None};
    std::atomic<std::uint32_t> nextEvent{UINT32_MAX};
    std::atomic<bool> mismatchedKeyOnce{false};
    std::atomic<bool> failDeregisterOnce{false};
    std::atomic<bool> failSendReleaseOnce{false};
    std::atomic<bool> holdDrain{false};
    std::atomic<bool> holdSendCompletions{false};
    std::atomic<bool> holdPostReturn{false};
    std::atomic<bool> holdAbortAck{false};
    // Stall this many ordinary IO packets without publishing a reply.
    std::atomic<unsigned> stallCommands{0};
    // Suppress the abort ACK to exercise the client's QP-error fallback.
    std::atomic<bool> dropAbortAck{false};
    std::atomic<unsigned> handshakes{0};
    std::atomic<unsigned> commands{0};
    std::atomic<unsigned> lastSendBytes{0};
    std::atomic<unsigned> replies{0};
    std::atomic<unsigned> abortRequests{0};
    std::atomic<unsigned> abortAcks{0};
    std::atomic<unsigned> lastAbortQp{UINT_MAX};
    std::atomic<unsigned> lateRepliesDropped{0};
    std::atomic<unsigned> probes{0};
    std::atomic<unsigned> largestBatch{0};
    std::atomic<unsigned> posts{0};
    std::atomic<unsigned> largestPost{0};
    std::atomic<unsigned> sentCompletions{0};
    std::atomic<unsigned> errorCompletions{0};
    std::atomic<unsigned> errorPolls{0};
    std::atomic<unsigned> drainSignals{0};
    std::atomic<unsigned> cidWraps{0};
    std::atomic<unsigned> liveQueues{0};
    std::atomic<unsigned> failedQueues{0};  // Live queues in ERR, including drained ones.
    std::atomic<unsigned> liveRegions{0};

    struct Impl;

private:
    std::unique_ptr<Impl> impl_;
};

}  // namespace kvclient::cpu_roce
