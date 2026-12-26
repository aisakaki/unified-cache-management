// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/worker.h"

#include <condition_variable>
#include <deque>
#include <list>
#include <random>
#include <thread>

namespace kv::v21 {

struct Worker::State {
    struct NodeQueue;
    struct Item {
        SubTaskRef source;
        std::weak_ptr<NodeQueue> queue;
        bool rechecking{};  // Only the owning WorkerLooper writes this.
        std::size_t isolateThrough{};  // End of never-grouped IO needing per-entry validation.
        std::optional<SliceState> probeState;  // Guarded by SubTask::progressLock.
        std::vector<BatchRef> reported;   // CompletionLooper only.
        // A returned result can be consumed before the entire WRGroup is safe.
        std::vector<BatchRef> waitingForWriters;
        SubTask& Sub() const { return *source.owner->subTasks[source.index]; }
    };
    using ItemRef = std::shared_ptr<Item>;
    struct NodeQueue {
        explicit NodeQueue(NodeId id) : node(id) {}
        NodeId node;
        std::mutex lock;  // Multiple producers, a single Worker consumer.
        std::deque<ItemRef> items;
        std::atomic<bool> deleting{false};
    };
    struct CurrentTask {
        TaskRef task;
        std::optional<NodeId> headNodeId;
        bool needReScan{};
        std::vector<NodeId> errorNodeIds;
    };
    struct Cursor {
        WorkerId workerId{};
        std::optional<CurrentTask> curTask;
        using QueueList = std::vector<std::shared_ptr<NodeQueue>>;
        std::shared_ptr<const QueueList> assigned;  // Atomic publication on view update.
        QueueList subTaskQueueList;  // Private shuffled traversal order.
        std::unique_ptr<BatchSender> pipeline;
        std::mt19937 random;
        // The context is owned by each source until the seal/handoff report arrives.
        std::unordered_map<SubBatchContext*, std::vector<ItemRef>> grouped;
    };
    struct Draft {
        std::vector<ResolvedIo> staging;
        SubBatch batch{};
        BatchRef context;
        std::vector<ItemRef> sources;
    };

    // Control plane owns the threads. Lock order: lifecycle -> table -> queue ->
    // subtask. Never enter Scheduler, CM or BatchSender with these locks held.
    std::mutex lifecycle;
    IoLimits limits{};
    SchedulerEvents* scheduler{};
    std::atomic<bool> stopping{true};
    std::mutex tableLock;
    std::unordered_map<NodeId, std::shared_ptr<NodeQueue>> nodes;
    std::vector<Cursor> workers;
    std::vector<std::thread> threads;
    std::thread completion;
    std::mutex pendingLock;
    std::list<ItemRef> pending;
    std::atomic<std::size_t> outstanding{0};
    std::condition_variable wake;
    std::mutex waitLock;

    void Pause();
    void WorkerLooper(WorkerId);
    bool Visit(Cursor&, NodeQueue&);
    void FinishRound(Cursor&, bool canContinuePacking);
    static ItemRef Front(NodeQueue&);
    static bool PrepareSlices(NodeQueue&, const ItemRef&, const BatchLimit&, Draft&);
    void ApplySubmission(Cursor&, Draft&, const SubmitResult&);
    static void ApplyFlush(Cursor&, const FlushReport&);
    static void CloseTail(SubTaskRef, StatusCode);
    void NoPath(Cursor&, const ItemRef&);
    void CompletionLooper();
    bool Collect(Item&);
    static void Backfill(SubTaskRef, const BatchSlice&);
    static void Expire(Item&, std::vector<BatchRef>&);
};

}  // namespace kv::v21
