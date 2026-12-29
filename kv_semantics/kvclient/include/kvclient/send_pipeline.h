// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// Each Worker runs its own SendPipeline. The pipeline selects a path, limits the batch, encodes
// commands and hands sealed groups to the provider.

#include "kvclient/dispatch.h"

namespace kvclient {

class BufferManager;
class Transport;
class WriteRspLooper;
struct SendPipelineImpl;

class SendPipeline final {
public:
    // Worker keeps one opaque local per visit, including visits made during a rescan.
    using Selection = ConnectionSelection;

    // Use the supplied services for one Worker.
    SendPipeline(WorkerId, const IoLimits&, ConnectionManager&, BufferManager&, WriteRspLooper&,
                 TransportProvider&, Transport&);
    // Release the per-Worker dispatch state after its WorkerLooper stops.
    ~SendPipeline();
    // Check availability for a rescan without selecting a path.
    bool HasAvailableConnection(const PathRequest&) const;
    // Capture the connection and eligible QPs before Worker requests Node credit.
    bool SelectConnection(const PathRequest&, Selection&);
    // After Node admission, select a QP in place and return the minimum of the configured,
    // disk, MTU and QP limits. Submit only after a positive limit for this request.
    std::size_t GetBatchLimit(const PathRequest&, Selection&);
    // Encode one command using the same selection. Charge realIoNum IOs and one WQE
    // regardless of the number of contributing Tasks. Bind the shared business context
    // before sending. A directed KeepAlive needs no business slice.
    Status SubmitBatch(const SubBatch&, const BatchRef&, const Selection&);
    // For a nonempty group, call BufferManager::SealSGEGroup once and pass the returned
    // descriptor to AsyncSend. Flush when full, out of WQEs or unable to pack more after a round.
    // A blocking Node request can also return needSeal before waiting.
    Status Flush(FlushReason);

private:
    std::unique_ptr<SendPipelineImpl> impl_;
};

}  // namespace kvclient
