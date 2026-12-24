// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/buffer.h"
#include "kv21/completion.h"
#include "kv21/connection.h"
#include "kv21/pipeline.h"
#include "kv21/router.h"
#include "kv21/scheduler.h"
#include "kv21/view.h"
#include "kv21/worker.h"

namespace kv::v21 {

// Optional composition root. No change to CreateKvClient or the production vtable.
// Dependencies are constructed before borrowers. Stop and join before reverse destruction.
class Instance final : private InstanceServices {
public:
    Instance(std::unique_ptr<Provider>, std::unique_ptr<LocalViewExchange>);
    ~Instance() override;
    KvClient& Client() noexcept;

private:
    Status Start(const KvClientConfig&, SchedulerEvents&) override;
    Status Stop() override;
    std::unique_ptr<Provider> provider_;
    std::unique_ptr<LocalViewExchange> exchange_;
    Router::Builder routes_;
    BufferManager buffers_;
    Worker transport_;
    ConnectionManager connections_;
    std::vector<std::unique_ptr<SendPipeline>> pipelines_;
    WriteRspLooper responses_;
    ViewManager views_;
    Scheduler scheduler_;
};

}  // namespace kv::v21
