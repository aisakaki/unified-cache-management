// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/dispatch.h"

namespace kv::v21 {

class Worker final : public TransportIngress, public ViewListener, public NodeCredits {
public:
    Worker();
    ~Worker() override;
    // Takes exclusive ownership, one sender per WorkerLooper. Stop joins before destruction.
    Status Start(const IoLimits&, SchedulerEvents&, std::vector<std::unique_ptr<BatchSender>> perWorker);
    Status Stop();
    // Transport owns the instance Node table. Pipeline adds one WQE per
    // command, response processing removes one on settlement, never per slice.
    Status AddNodeWQE(NodeId, std::size_t) noexcept override;
    Status ReduceNodeWQE(NodeId, std::size_t) noexcept override;
    Status NotifyViewUpdate(SnapshotRef) override;
    Status AddSubTasks(const TaskRef&, Range<EnqueueOutcome>) override;

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
