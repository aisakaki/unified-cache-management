// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/scheduler.h"
#include <condition_variable>
#include <deque>

namespace kv::v21 {

struct Scheduler::State {
    InstanceServices& services;
    const SnapshotSource& snapshots;
    TransportIngress& transport;
    Provider& provider;
    struct Record {
        TaskRef task;
        std::mutex mutex;
        std::condition_variable ready;
        // task->snapshot is the sole selected version. Never retain caller IoContext&.
        bool finalized{};
    };
    std::mutex registryLock;
    std::unordered_map<TaskId, std::shared_ptr<Record>> active;
    std::unordered_map<TaskId, std::shared_ptr<Record>> claimable;
    std::mutex queueLock;
    std::deque<TaskRef> taskQueue;
    std::deque<TaskRef> sendTasks;
    Status Accept(InputRequest&&, IoContext& caller, TaskId&);
    // Exact version or latest published. No fallback on miss. No caller reference retained.
    // Write the actual epoch into caller, not just into InputRequest::context.
    Status SelectSnapshot(IoContext& caller, SnapshotRef& selected) const;
    void TaskLooper();
    Status Resolve(const InputRequest&, std::vector<ResolvedIo>&);
    Status Split(Task&);
    Status Dispatch(const TaskRef&);
    void FinalizeTask(const TaskRef&);
};

}  // namespace kv::v21
