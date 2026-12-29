// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// WorkerImpl tracks local scheduling progress, errors and rescans. Each normal round takes
// at most one batch per Node. Connection selection precedes Node admission.

#include "worker.h"
#include "kvclient/send_pipeline.h"
#include "inflight_nodes.h"
#include <random>
#include <unordered_map>
#include <unordered_set>

namespace kvclient {

struct WorkerImpl {
    // Failed Nodes share the first error timestamp. Backpressure alone starts no timer.
    struct ErrorTask {
        TimePoint timestamp;
        std::unordered_set<NodeId> errorNodes;

        // Expire only when the elapsed time strictly exceeds ioSendTimeout.
        bool IsTimeout(TimePoint now, std::chrono::milliseconds timeout) const;
    };

    WorkerId workerId;
    WorkerQueues& queues;
    InflightNodes& inflightNodes;
    Scheduler& scheduler;
    std::unique_ptr<SendPipeline> pipeline;
    std::chrono::milliseconds ioSendTimeout;
    // Each Worker holds its own reference to the head of the shared send queue.
    TaskRef curTask;
    std::optional<NodeId> headNodeId;
    std::optional<NodeId> tailNodeId;
    std::vector<NodeId> curNodeList;
    std::mt19937 random;  // Seed once per Worker. Shuffle non-error Nodes for each Task.
    std::unordered_map<TaskId, ErrorTask> errorTasks;
    // Admitted Nodes with work left through curTask can still make progress during contention.
    std::unordered_map<TaskId, std::unordered_set<NodeId>> rescanTasks;

    // Recompute blockingAcquire for each Allocate attempt, including retries after Rescan.
    // Compare this Worker's occupied Nodes with half the average Node budget. Equality
    // permits blocking. Also allow blocking if there are no rescans, the budget
    // is unlimited or workerCount is zero.
    static bool ShouldBlockForNode(bool hasRescans, std::size_t occupiedNodes,
                                   std::int32_t nodeLimit, std::size_t workerCount) noexcept;

    // Read the FIFO head and place error Nodes ahead of the shuffled Node list.
    void BeginRound();
    // Forward SubTask::keepAliveTarget unchanged in PathRequest. CM selects the connection and QP.
    // Check the head against curTask or ErrorTasks. Create a local SendPipeline::Selection
    // before the Allocate loop. Reuse it across Node retries, rescans and early flushes
    // until submission or the end of this visit.
    // On needSeal, flush a nonempty group and retry without consuming IO.
    void Visit(NodeQueue&);
    // Check admitted Nodes with HasAvailableConnection. Each rescan visit uses its own
    // local selection. If unavailable, skip Nodes with outstanding WQEs and move idle
    // Nodes to ErrorTasks after releasing their credit.
    void Rescan();
    // Retire a fully traversed Task when no rescans remain. Continue filling from the next Task
    // or flush if the full round found no packable IO.
    void FinishRound();
    // Take up to batchLimit compatible IOs and pass the selection from GetBatchLimit
    // unchanged to SubmitBatch. KeepAlive travels separately.
    // Advance each child's cursor and append its slice together under the parent's
    // progressLock. Release it before visiting another Task or submitting.
    Status BuildSubBatch(NodeQueue&, std::size_t batchLimit, const SendPipeline::Selection&);
    // Add the Node and set the timestamp only on the first error for this Task.
    void MarkError(TaskId, NodeId, TimePoint);
    // Remove a recovered or expired Node and drop the Task entry when empty.
    void RemoveError(TaskId, NodeId);
};

}  // namespace kvclient
