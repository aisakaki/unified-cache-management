// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/path.h"
#include "kv21/topology.h"
#include <atomic>
#include <mutex>

namespace kv::v21 {

struct CommandOptions {
    QueryMode queryMode;
    // Additional command-level compatibility fields require protocol confirmation.
};
struct ResolvedIo {
    KvnsId kvns;
    ResolvedKey key;
    Buffer buffer;  // Load / Store only. Never adjust local address by remote offset.
    std::uint32_t offset;
};
struct InputRequest {
    std::string kvns;
    Command command;
    CommandOptions options;
    IoContext context;  // Owned task copy. Never an asynchronous output reference.
    std::variant<std::vector<CacheKey>, std::vector<KVBuffer>> input;
};
struct SlotKey {
    WRGroupId wrGroupId;
    SlotId slotId;
};
struct IoResult {
    StatusCode code{StatusCode::IN_PROGRESS};
    std::optional<bool> exists;
    std::optional<std::size_t> valueSize;
};
struct SubBatchContext {
    std::optional<SlotKey> response;
    std::atomic<bool> writersStopped{false};  // Independent of completion.
    std::vector<IoResult> results;  // Pre-sized; no references into WR storage.
    StatusCode commandStatus{StatusCode::IN_PROGRESS};  // Also used by directed probes.
    std::atomic<bool> completed{false};  // WriteRspLooper release, CompletionLooper acquire.

    // The existing timeout bridge deduplicates reports per connection. Scheduling
    // never observes a route, and retaining a result must not pin its connection.
    bool SameTimeoutTarget(const SubBatchContext& other) const noexcept
    {
        return this == &other || (timeoutPath && other.timeoutPath &&
                                 timeoutPath->connId == other.timeoutPath->connId);
    }
private:
    friend class SendPipeline;
    friend class Instance;
    std::optional<PathId> timeoutPath;  // Written before handoff. Not a selection token.
};
using BatchRef = std::shared_ptr<SubBatchContext>;
struct BatchSlice {
    BatchRef batch;
    std::size_t batchStart;
    std::size_t subTaskStart;
    std::size_t count;
};
enum class SliceState { Reserved, Grouped, HandedOff, Reverted };
struct PendingSlice {
    BatchSlice slice;
    SliceState state;
};
struct SubTask {
    NodeId nodeId;
    std::vector<std::size_t> originalIndices;
    // Starts on transport enqueue, including queue time. Expiry requires disconnect
    // for affected paths. Neither expiry nor disconnection proves DMA has stopped.
    TimePoint deadline;
    std::optional<Probe> keepAlive;
    BatchRef probeCompletion;  // No business slice or user-visible TaskId.
    std::mutex progressLock;  // Worker and CompletionLooper; no callbacks under this lock.
    std::size_t cursor{};
    std::size_t retryTime{};
    std::vector<PendingSlice> batchSlices;
    bool timedOut{};
    bool registrationClosed{};
    bool completionNotified{};
};
struct Task {
    TaskId taskId{kInvalidTaskId};
    InputRequest request;
    std::vector<ResolvedIo> io;
    SnapshotRef snapshot;
    // Stable indices until dispatch and all readers have finished. No parent ownership cycle.
    std::vector<std::unique_ptr<SubTask>> subTasks;
    TaskResult result;  // result.entryStatus has one element per original input.
    std::atomic<std::size_t> remaining{0};
    std::atomic<bool> dispatchClosed{false};
};
using TaskRef = std::shared_ptr<Task>;
// A queued reference pins the parent. A SubTask has no owning link back to the Task.
struct SubTaskRef {
    TaskRef owner;
    std::size_t index;
};
struct EnqueueOutcome {
    std::size_t index;
    Status status{StatusCode::IN_PROGRESS, {}};  // Only explicit OK transfers an item.
};
class TransportIngress {
public:
    virtual ~TransportIngress() = default;
    // Per-index acceptance. Unaccepted items stay with the caller. No all-or-none promise.
    virtual Status AddSubTasks(const TaskRef&, Range<EnqueueOutcome> outcomes) = 0;
};
class SchedulerEvents {
public:
    virtual ~SchedulerEvents() = default;
    // Scheduler owns the single sendTasks queue. Each Worker pins the head
    // in its own curTask, with independent progress. No wait for responses.
    virtual TaskRef FrontSendTask() const = 0;
    // Conditional removal only after ALL workers are done with this head and dispatch is closed.
    virtual bool TryRetireHead(const TaskRef&) = 0;
    virtual void CompleteSubTask(SubTaskRef) = 0;
    virtual Status DisconnectTimedOut(const BatchRef&) = 0;
};

}  // namespace kv::v21
