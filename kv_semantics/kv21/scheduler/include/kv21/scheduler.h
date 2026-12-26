// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv_client.h"
#include "kv21/tasks.h"
#include "kv21/provider.h"

namespace kv::v21 {

// Composition hook for Init/Shutdown; this is an instance boundary, not an extra subsystem.
class InstanceServices {
public:
    virtual ~InstanceServices() = default;
    virtual Status Start(const KvClientConfig&, SchedulerEvents&) = 0;
    virtual Status Stop() = 0;
    virtual Status DisconnectTimedOut(const BatchRef&) = 0;
};
class Scheduler final : public KvClient, public SchedulerEvents {
public:
    Scheduler(InstanceServices&, const SnapshotSource&, TransportIngress&, Provider&);
    ~Scheduler() override;
    Status Init(const KvClientConfig&) override;
    Status Shutdown() override;
    // The caller supplies an actual context. Its epoch is in/out. Do not retain
    // a borrowed reference in TaskQueue or use QueryResult for the selected epoch.
    Status QueryAsync(std::string, const std::vector<CacheKey>&, TaskId&,
                      IoContext& context, QueryMode = QueryMode::PREFIX) override;
    Status LoadAsync(std::string, const std::vector<KVBuffer>&, TaskId&,
                     IoContext& context) override;
    Status LoadAsyncWithConsistence(std::string, const std::vector<KVBuffer>&, TaskId&,
                                    IoContext& context) override;
    Status StoreAsync(std::string, const std::vector<KVBuffer>&, TaskId&,
                      IoContext& context) override;
    Status DeleteAsync(std::string, const std::vector<CacheKey>&, TaskId&,
                       IoContext& context) override;
    bool Check(TaskId) override;
    Status Wait(TaskId, std::uint64_t timeoutMs, TaskResult&) override;
    Status GetFinished(const std::vector<TaskId>&, std::vector<TaskResult>&) override;
    Status RegisterRegions(const std::vector<MemoryRegion>&, std::vector<RegisteredMemory>&) override;
    Status UnregisterRegions(const std::vector<RegisteredMemory>&) override;
    TaskRef FrontSendTask() const override;
    bool TryRetireHead(const TaskRef&) override;
    void CompleteSubTask(SubTaskRef) override;
    Status DisconnectTimedOut(const BatchRef&) override;

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
