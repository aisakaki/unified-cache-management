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

// Explicit laboratory fixtures, independent from production config parsing.
struct ReferenceOptions {
    IoLimits limits{1,2,16,8192,Backend::CpuRoce,-1,std::chrono::milliseconds(1000),32,{}};
    ConnectionOptions links{};
    std::size_t scanners{1};
    std::size_t virtualNodes{20};
    std::vector<std::string> namespaces{"default"};
    // Optional full view settings for mixed node types or the injected local exchange.
    std::optional<ViewConfig> view;
};
// Optional composition root. No change to CreateKvClient or the production vtable.
// CM borrows transport for probes. Stop the Worker-owned pipelines before
// stopping completion and CM, while the buffer provider is still alive.
class Instance final : private InstanceServices {
public:
    Instance(std::unique_ptr<Provider>, std::unique_ptr<LocalViewExchange>, ReferenceOptions = {});
    // Tests inject a complete newer view, without pretending to have a live source.
    Status PublishForTest(GlobalView, GlobalEpoch);
    Status GetSnapshotForTest(std::uint64_t, SnapshotRef&) const;
    ~Instance() override;
    KvClient& Client() noexcept;

private:
    Status Start(const KvClientConfig&, SchedulerEvents&) override;
    Status Stop() override;
    ReferenceOptions options_;
    unsigned stage_{};
    std::mutex publication_;
    std::unique_ptr<Provider> provider_;
    std::unique_ptr<LocalViewExchange> exchange_;
    Router::Builder routes_;
    BufferManager buffers_;
    Worker transport_;
    ConnectionManager connections_;
    WriteRspLooper responses_;
    ViewManager views_;
    Scheduler scheduler_;
};

}  // namespace kv::v21
