// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// Scheduler splits a Task by Node. Workers combine compatible IOs across Tasks. Batch slices
// map the shared command results back to each input position.

#include "kvclient/connection_manager.h"
#include <atomic>
#include <mutex>
#include <optional>

namespace kvclient {

// One input entry after resolving its namespace and full 16-byte key.
struct ResolvedIo {
    KvnsId kvns;
    ResolvedKey key;
    Buffer buffer;  // Load / Store only. Never adjust local address by remote offset.
    std::uint32_t offset;
};
// Identify the response slot associated with a command while the slot is in use.
struct SlotKey {
    WRGroupId wrGroupId;
    SlotId slotId;
};
// One result in command order before mapping it back to the original request.
struct IoResult {
    StatusCode code{StatusCode::IN_PROGRESS};
    std::optional<bool> exists;
    std::optional<std::size_t> valueSize;
};
// One context per business command. Slices keep the results alive after slot reuse.
struct SubBatchContext {
    std::optional<SlotKey> response;
    std::vector<IoResult> results;  // Owns results independently of WR storage.
    std::atomic<bool> completed{false};  // WriteRspLooper release, CompletionLooper acquire.
};
using BatchRef = std::shared_ptr<SubBatchContext>;
// Map results[batchStart + i] to entryStatus[originalIndices[subTaskStart + i]].
struct BatchSlice {
    BatchRef batch;
    std::size_t batchStart;
    std::size_t subTaskStart;
    std::size_t count;
};
// Scheduler supplies the routing result. CM supplies the target for directed KeepAlive.
struct SubTask {
    NodeId nodeId;
    std::vector<std::size_t> originalIndices;
    std::optional<PathId> keepAliveTarget;
    std::size_t cursor{};
    std::vector<BatchSlice> batchSlices{};
    bool completionReported{};  // Siblings can keep this Task in later completion scans.
};
// Workers read the resolved inputs and write each result at its original position.
struct Task {
    TaskId taskId{kv::kInvalidTaskId};
    Command command;
    QueryMode queryMode{QueryMode::PREFIX};  // Applies only to queries.
    std::vector<ResolvedIo> io;
    // Finish splitting before dispatch. All queued references use stable child indices.
    std::vector<SubTask> subTasks;
    TaskResult result;  // Per-entry status and Query data in input order.
    // Protect child cursors and slices during Worker updates and completion scans.
    std::mutex progressLock;
};
using TaskRef = std::shared_ptr<Task>;
// A queued reference pins the parent. A SubTask has no owning link back to the Task.
struct SubTaskRef {
    TaskRef owner;
    std::size_t index;
};

}  // namespace kvclient
