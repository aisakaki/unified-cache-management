// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/worker.h"
#include <deque>

namespace kv::v21 {

struct Worker::State {
    struct NodeQueue {
        NodeId node;
        std::mutex lock;  // Business + CM producers, one Worker consumer.
        std::deque<SubTaskRef> subTaskQueue;
        bool deleting{};
    };
    struct CurrentTask {
        TaskRef task;  // Pins the parent. No copy of the IO or result arrays.
        std::optional<NodeId> headNodeId;
        bool needReScan{};
        std::vector<NodeId> errorNodeIds;
    };
    struct Cursor {
        WorkerId workerId;
        std::optional<CurrentTask> curTask;  // Each Worker owns its own scheduling progress.
        std::vector<std::shared_ptr<NodeQueue>> subTaskQueueList;
        std::unique_ptr<BatchSender> pipeline;
    };
    struct Draft {
        std::vector<ResolvedIo> staging;  // Bind batch.io after gathering non-contiguous items.
        SubBatch batch;
        BatchRef context;
        std::vector<SubTaskRef> sources;
    };
    SchedulerEvents* scheduler;
    std::vector<Cursor> workers;
    std::mutex pendingLock;
    std::vector<SubTaskRef> pending;  // Includes grouped items no longer present at a queue head.
    void WorkerLooper(WorkerId);
    Status PrepareSlices(NodeQueue&, const BatchLimit&, Draft&);
    // NoPackableIoAfterRound only after the full traversal, including eligible probes.
    // A blocked round is not evidence that the current task may be retired.
    void FinishRound(Cursor&, bool canContinuePacking);
    void ApplySubmission(Draft&, const SubmitResult&);
    void ApplyFlush(const FlushReport&);
    void CompletionLooper();
    void Backfill(SubTaskRef, const BatchSlice&);
    void Expire(SubTaskRef, TimePoint);
    void FinishProbe(SubTaskRef);  // Observe probeCompletion, never call Scheduler for probes.
};

}  // namespace kv::v21
