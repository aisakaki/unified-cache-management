// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// Instance owns the SDK lifecycle. Scheduler handles tasks and the selected provider
// handles registration of caller-owned memory.

#include "kv_client.h"
#include "kvclient/buffer_manager.h"
#include "kvclient/connection_manager.h"
#include "kvclient/scheduler.h"
#include "kvclient/transport.h"
#include "kvclient/transport_provider.h"
#include "kvclient/view_manager.h"
#include <utility>

namespace kvclient {

// Read sge.group.capacity before buffer allocation. Missing selects the default.
// Reject non-decimal values or capacities outside [32, 1024] without changing limits.
Status ReadSgeGroupCapacity(const kv::KvClientConfig& config, IoLimits& limits);

class Instance final : public kv::KvClient {
public:
    // Own the provider and view exchange used by the client modules.
    Instance(std::unique_ptr<TransportProvider>, std::unique_ptr<LocalViewExchange>);
    // Destroy instance services after the client and its background work have stopped.
    ~Instance() override;

    // Call ReadSgeGroupCapacity first. For NPU, ensure the runtime and the allocation
    // thread's device context are ready before buffers_.Init(limits) calls Malloc.
    // Once buffers are ready, call provider_->Init(limits, options, buffers_.Layout())
    // before starting Transport with the same limits.
    // Bind Transport to scheduler_ and register both listeners before the first view
    // update. Start the scheduler after the dependencies are ready.
    Status Init(const kv::KvClientConfig&) override;
    // Drain scheduler_ while Transport can still complete requests. Stop all buffer
    // users and call provider_->Shutdown() before buffers_.Shutdown(). Keep the
    // provider available for Free until BufferManager releases its storage.
    Status Shutdown() override;

    // Scheduler owns the task IDs, inputs and ordered results.
    Status QueryAsync(std::string kvns, const std::vector<CacheKey>& keys, TaskId& id,
                      const IoContext& context = {}, QueryMode mode = QueryMode::PREFIX) override
    {
        return scheduler_.QueryAsync(std::move(kvns), keys, id, context, mode);
    }
    Status LoadAsync(std::string kvns, const std::vector<KVBuffer>& entries, TaskId& id,
                     const IoContext& context = {}) override
    {
        return scheduler_.LoadAsync(std::move(kvns), entries, id, context);
    }
    Status LoadAsyncWithConsistence(std::string kvns, const std::vector<KVBuffer>& entries,
                                    TaskId& id, const IoContext& context = {}) override
    {
        return scheduler_.LoadAsyncWithConsistence(std::move(kvns), entries, id, context);
    }
    Status StoreAsync(std::string kvns, const std::vector<KVBuffer>& entries, TaskId& id,
                      const IoContext& context = {}) override
    {
        return scheduler_.StoreAsync(std::move(kvns), entries, id, context);
    }
    Status DeleteAsync(std::string kvns, const std::vector<CacheKey>& keys, TaskId& id,
                       const IoContext& context = {}) override
    {
        return scheduler_.DeleteAsync(std::move(kvns), keys, id, context);
    }
    bool Check(TaskId id) override { return scheduler_.Check(id); }
    Status Wait(TaskId id, std::uint64_t timeoutMs, TaskResult& result) override
    {
        return scheduler_.Wait(id, timeoutMs, result);
    }
    Status GetFinished(const std::vector<TaskId>& ids, std::vector<TaskResult>& results) override
    {
        return scheduler_.GetFinished(ids, results);
    }

    // Borrow the caller's descriptors for the duration of each provider call.
    Status RegisterRegions(const std::vector<MemoryRegion>& regions,
                           std::vector<RegisteredMemory>& registered) override
    {
        return provider_->RegisterRegions({regions.data(), regions.size()}, registered);
    }
    Status UnregisterRegions(const std::vector<RegisteredMemory>& registered) override
    {
        return provider_->UnregisterRegions({registered.data(), registered.size()});
    }

private:
    std::unique_ptr<TransportProvider> provider_;
    std::unique_ptr<LocalViewExchange> exchange_;
    BufferManager buffers_;
    Transport transport_;
    ConnectionManager connections_;
    ViewManager views_;
    Scheduler scheduler_;
};

}  // namespace kvclient
