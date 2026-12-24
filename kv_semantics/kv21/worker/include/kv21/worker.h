// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/dispatch.h"

namespace kv::v21 {

class Worker final : public TransportIngress, public ViewListener {
public:
    Worker();
    ~Worker() override;
    Status Start(const IoLimits&, SchedulerEvents&, Range<BatchSender* const> perWorker);
    Status Stop();
    Status NotifyViewUpdate(SnapshotRef) override;
    Status AddSubTasks(const TaskRef&, Range<EnqueueOutcome>) override;

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
