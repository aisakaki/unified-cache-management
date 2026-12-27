// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/worker.h"

#include <condition_variable>
#include <deque>
#include <list>
#include <random>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace kv::v21 {

struct Worker::State {
    struct NodeQueue;
    struct Item {
        SubTaskRef source;
        std::weak_ptr<NodeQueue> queue;
        bool errorExpired{};  // Under progressLock. Do not overwrite the terminal error on a late slice.
        std::size_t isolateThrough{};  // End of never-grouped IO needing per-entry validation.
        std::optional<SliceState> probeState;  // Guarded by SubTask::progressLock.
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
    struct InflightNode {
        explicit InflightNode(NodeId id) : nodeId(id) {}
        NodeId nodeId;
        std::atomic<std::size_t> wqeNum{0};
        std::atomic<bool> active{true};
        bool retained{true};  // Under admission. Includes draft and pending rescan.
    };
    struct InflightNodes {
        using Node = std::shared_ptr<InflightNode>;
        using Partition = std::unordered_map<NodeId, Node>;
        // One owner per partition. Readers can settle while the owner inserts.
        std::vector<std::shared_ptr<const Partition>> partitions;
        std::atomic<std::size_t> count{0};
        std::int32_t limit{32};
        std::mutex admission;
        std::condition_variable available;
        std::deque<WorkerId> waiters;
        bool stopping{};
        Node Get(NodeId) const;
        bool Allocate(NodeQueue&, bool blockingAcquire);
        void Release(NodeId);
        void Reclaim(const Node&);
        void Stop();
    };
    struct ErrorTask {
        explicit ErrorTask(TimePoint now) : timestamp(now) {}
        TimePoint timestamp;
        std::unordered_set<NodeId> errorNodes;
        // Reference interpretation: retain the one original Task timestamp
        // and exclude only intervals with pressure on every remaining node.
        std::unordered_set<NodeId> pressured;
        std::optional<TimePoint> pausedAt;
        TimePoint::duration excluded{};
        void UpdateClock(TimePoint);
        void Remove(NodeId);
    };
    struct Cursor {
        WorkerId workerId{};
        TaskRef curTask;
        std::optional<NodeId> headNodeId;
        std::optional<NodeId> tailNodeId;
        std::unordered_map<TaskId, ErrorTask> errorTasks;
        std::unordered_map<TaskId, std::unordered_set<NodeId>> rescanTasks;
        NodeQueue* blocked{};  // Borrowed from the current traversal only.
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
    InflightNodes inflightNodes;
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
    bool Visit(Cursor&, NodeQueue&, bool blockingAcquire = false);
    bool Rescan(Cursor&);
    bool Pack(Cursor&, NodeQueue&, const ItemRef&, const PathRequest&);
    static void RemoveError(Cursor&, TaskId, NodeId);
    static void ClearRescan(Cursor&, TaskId, NodeId);
    void DropQueue(Cursor&, NodeId);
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
};

}  // namespace kv::v21
