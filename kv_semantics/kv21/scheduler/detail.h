// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/scheduler.h"
#include <condition_variable>
#include <deque>
#include <thread>

namespace kv::v21 {

struct Scheduler::State {
    State(InstanceServices& s, const SnapshotSource& v, TransportIngress& t, Provider& p)
        : services(s), snapshots(v), transport(t), provider(p) {}
    InstanceServices& services;
    const SnapshotSource& snapshots;
    TransportIngress& transport;
    Provider& provider;
    struct Record {
        TaskRef task;
        std::mutex mutex;
        std::condition_variable ready;
        // task->snapshot is the sole selected version. Never retain caller IoContext&.
        std::vector<bool> counted;
        bool claimed{};  // Under registryLock. Check still observes this record while Wait blocks.
        bool finalized{};
    };
    std::mutex lifecycle;
    std::atomic<bool> accepting{false};
    bool started{};
    std::thread looper;
    std::condition_variable wake;
    TaskId next{1};
    std::size_t limit{};
    std::atomic<std::uint64_t> waitMs{0};
    std::mutex registryLock;
    std::condition_variable drained;
    std::unordered_map<MRHandle, RegisteredMemory> regions;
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
    void Complete(SubTaskRef);
    bool Retire(const TaskRef&);
    void Fail(const TaskRef&, Status);
};

}  // namespace kv::v21
