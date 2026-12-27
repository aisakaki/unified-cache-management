// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/dispatch.h"

namespace kv::v21 {

// One instance per Worker, entered only from that WorkerLooper.
class SendPipeline final : public BatchSender {
public:
    SendPipeline(WorkerId, const IoLimits&, PathControl&, Buffers&, ResponseSlots&, Provider&, NodeCredits&);
    ~SendPipeline() override;
    Availability HasAvailableConnection(const PathRequest&) const override;
    BatchLimit GetBatchLimit(const PathRequest&) override;
    SubmitResult SubmitBatch(const SubBatch&, const BatchRef&) override;
    void CancelSelection() noexcept override;
    FlushReport Flush(FlushReason) override;

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
