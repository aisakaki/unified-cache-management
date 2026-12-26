// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "detail.h"

#include <algorithm>
#include <limits>

namespace kv::v21 {

using Clock = std::chrono::steady_clock;

Worker::Worker() : state_(std::make_unique<State>()) {}

Worker::~Worker()
{
    // A still active device is not evidence that its buffers are safe to free.
    while (Stop().code == StatusCode::RESOURCE_BUSY) {
        state_->Pause();
    }
}

Status Worker::Start(const IoLimits& limits, SchedulerEvents& scheduler,
                     std::vector<std::unique_ptr<BatchSender>> pipelines)
{
    auto& st = *state_;
    std::lock_guard<std::mutex> life(st.lifecycle);
    if (st.completion.joinable()) {
        return Status::Error(StatusCode::RESOURCE_BUSY, "worker already active");
    }
    if (!limits.sendCores || !limits.workersPerCore || pipelines.empty() ||
        limits.sendCores > std::numeric_limits<std::size_t>::max() / limits.workersPerCore ||
        limits.sendCores * limits.workersPerCore != pipelines.size() ||
        !limits.batchIo || limits.subTaskTimeout.count() < 0) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "invalid worker limits");
    }
    for (const auto& pipeline : pipelines) {
        if (!pipeline) {
            return Status::Error(StatusCode::INVALID_ARGUMENT, "one pipeline per worker required");
        }
    }

    st.scheduler = &scheduler;
    st.limits = limits;
    try {
        st.workers.resize(pipelines.size());
        for (std::size_t i = 0; i < pipelines.size(); ++i) {
            auto& c = st.workers[i];
            c.workerId = i;
            c.pipeline = std::move(pipelines[i]);
            c.random.seed(static_cast<unsigned>(Clock::now().time_since_epoch().count() ^ i));
        }
        // Hold the ingress lock until all consumers exist.
        std::lock_guard<std::mutex> lock(st.tableLock);
        st.stopping = false;
        try {
            st.completion = std::thread(&State::CompletionLooper, &st);
            for (std::size_t i = 0; i < pipelines.size(); ++i) {
                st.threads.emplace_back(&State::WorkerLooper, &st, i);
            }
        } catch (...) {
            st.stopping = true;
            throw;
        }
    } catch (...) {
        st.wake.notify_all();
        for (auto& t : st.threads) { t.join(); }
        if (st.completion.joinable()) { st.completion.join(); }
        st.threads.clear();
        st.workers.clear();
        return Status::Error(StatusCode::INTERNAL_ERROR, "failed to start worker threads");
    }
    return Status::OK();
}

Status Worker::Stop()
{
    auto& st = *state_;
    std::lock_guard<std::mutex> life(st.lifecycle);
    if (!st.completion.joinable()) { return Status::OK(); }
    {
        std::lock_guard<std::mutex> lock(st.tableLock);
        st.stopping = true;
    }
    st.wake.notify_all();
    for (auto& t : st.threads) { t.join(); }
    st.threads.clear();
    if (st.outstanding.load() != 0) {
        return Status::Error(StatusCode::RESOURCE_BUSY, "waiting for command settlement or stopped writers");
    }
    st.completion.join();
    // Drop pipeline references outside the queue lock, while CM/BM and the
    // completion table are still alive.
    decltype(st.workers) retired;
    {
        std::lock_guard<std::mutex> lock(st.tableLock);
        retired.swap(st.workers);
        st.nodes.clear();
    }
    return Status::OK();
}

Status Worker::NotifyViewUpdate(SnapshotRef snapshot)
{
    if (!snapshot) { return Status::Error(StatusCode::INVALID_ARGUMENT, "missing snapshot"); }
    auto& st = *state_;
    std::lock_guard<std::mutex> lock(st.tableLock);
    if (st.stopping) { return Status::Error(StatusCode::NOT_INITIALIZED, "worker stopped"); }
    decltype(st.nodes) next;
    for (const auto& pair : snapshot->view.nodeViews) {
        auto prev = st.nodes.find(pair.first);
        auto q = prev == st.nodes.end() ? std::make_shared<State::NodeQueue>(pair.first) : prev->second;
        next.emplace(pair.first, std::move(q));
    }
    std::vector<std::shared_ptr<State::Cursor::QueueList>> assigned;
    for (std::size_t i = 0; i < st.workers.size(); ++i) {
        assigned.push_back(std::make_shared<State::Cursor::QueueList>());
    }
    for (const auto& node : next) {
        assigned[node.first % assigned.size()]->push_back(node.second);
    }
    for (auto& pair : st.nodes) {
        if (!next.count(pair.first)) {
            // A new incarnation of the same NodeId gets a different queue. A
            // reservation already issued by the consumer resolves normally.
            std::lock_guard<std::mutex> qguard(pair.second->lock);
            pair.second->deleting = true;
        }
    }
    st.nodes.swap(next);
    for (auto& c : st.workers) {
        std::shared_ptr<const State::Cursor::QueueList> list = assigned[c.workerId];
        std::atomic_store_explicit(&c.assigned, std::move(list), std::memory_order_release);
    }
    st.wake.notify_all();
    return Status::OK();
}

Status Worker::AddSubTasks(const TaskRef& task, Range<EnqueueOutcome> outcomes)
{
    if (!task || !outcomes.data || !outcomes.size || outcomes.size != task->subTasks.size()) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "one outcome per subtask required");
    }
    auto& st = *state_;
    std::vector<bool> used(task->io.size());
    std::lock_guard<std::mutex> table(st.tableLock);
    std::size_t accepted = 0;
    for (std::size_t i = 0; i < outcomes.size; ++i) {
        auto& result = outcomes.data[i];
        result.index = i;
        result.status = Status::Error(StatusCode::INVALID_ARGUMENT, "invalid subtask");
        if (st.stopping) {
            result.status = Status::Error(StatusCode::NOT_INITIALIZED, "worker stopped");
            continue;
        }
        const auto& sub = task->subTasks[i];
        if (!sub) { continue; }
        auto it = st.nodes.find(sub->nodeId);
        if (it == st.nodes.end()) {
            result.status = Status::Error(StatusCode::NOT_FOUND, "no queue in current view");
            continue;
        }
        if (sub->keepAlive) {
            if (sub->keepAlive->node != sub->nodeId || !sub->originalIndices.empty()) { continue; }
        } else {
            if (sub->originalIndices.empty() || task->result.entryStatus.size() != task->io.size()) { continue; }
            if (task->request.command == Command::Exist &&
                (!task->result.queryResult || task->result.queryResult->exists.size() != task->io.size())) {
                continue;
            }
            bool valid = true;
            for (auto index : sub->originalIndices) {
                if (index >= used.size() || used[index]) {
                    valid = false;
                    break;
                }
                used[index] = true;
            }
            if (!valid) { continue; }
        }
        auto entry = std::make_shared<State::Item>();
        entry->source = {task, i};
        entry->queue = it->second;
        {
            std::lock_guard<std::mutex> queue(it->second->lock);
            std::lock_guard<std::mutex> guard(sub->progressLock);
            if (sub->deadline != TimePoint{} || sub->registrationClosed) { continue; }
            std::lock_guard<std::mutex> add(st.pendingLock);
            it->second->items.push_back(entry);
            try {
                st.pending.push_back(entry);
            } catch (...) {
                it->second->items.pop_back();
                result.status = Status::Error(StatusCode::INTERNAL_ERROR, "completion registration");
                continue;
            }
            const auto now = Clock::now();
            const auto maximum = std::chrono::duration_cast<std::chrono::milliseconds>(TimePoint::max() - now);
            const auto timeout = st.limits.subTaskTimeout;
            // As in develop TaskDeadline, zero disables the transport timer.
            sub->deadline = !timeout.count() || timeout >= maximum ? TimePoint::max() : now + timeout;
            ++st.outstanding;
            result.status = Status::OK();
            ++accepted;
        }
    }
    st.wake.notify_all();
    if (!accepted) { return outcomes.data[0].status; }
    if (accepted != outcomes.size) {
        return Status::Error(StatusCode::PARTIAL_FAILED, "see individual enqueue outcomes");
    }
    return Status::OK();
}

void Worker::State::Pause()
{
    // Completion has no interrupt port in R2. Bound polling CPU cost for the lab.
    std::unique_lock<std::mutex> lock(waitLock);
    wake.wait_for(lock, std::chrono::microseconds(100));
}

Worker::State::ItemRef Worker::State::Front(NodeQueue& q)
{
    // Caller holds q.lock. Remove retired entries even if another Task is now head.
    while (!q.items.empty()) {
        auto item = q.items.front();
        std::lock_guard<std::mutex> guard(item->Sub().progressLock);
        if (!item->Sub().registrationClosed) { return item; }
        q.items.pop_front();
    }
    return {};
}

void Worker::State::CloseTail(SubTaskRef source, StatusCode code)
{
    auto& sub = *source.owner->subTasks[source.index];
    for (auto i = sub.cursor; i < sub.originalIndices.size(); ++i) {
        source.owner->result.entryStatus[sub.originalIndices[i]] = Status{code, {}};
    }
    sub.cursor = sub.originalIndices.size();
    sub.registrationClosed = true;
}

void Worker::State::NoPath(Cursor& c, const ItemRef& item)
{
    auto& sub = item->Sub();
    std::lock_guard<std::mutex> guard(sub.progressLock);
    if (sub.registrationClosed) { return; }
    if (sub.keepAlive || (item->rechecking && ++sub.retryTime >= limits.pathRetryLimit)) {
        CloseTail(item->source, StatusCode::CONNECTION_ERROR);
        return;
    }
    item->rechecking = true;
    if (c.curTask) { c.curTask->errorNodeIds.push_back(sub.nodeId); }
}

// One Worker consumes this queue. Do not hold the queue or progress locks
// while calling the pipeline: SubmitBatch may complete synchronously.
bool Worker::State::PrepareSlices(NodeQueue& q, const ItemRef& head, const BatchLimit& limit,
                                  Draft& draft)
{
    std::lock_guard<std::mutex> queue(q.lock);
    if (q.deleting || Front(q) != head) { return false; }
    auto& task = *head->source.owner;
    draft.context = std::make_shared<SubBatchContext>();
    draft.batch.request = {q.node, head->Sub().keepAlive ? Command::KeepAlive : task.request.command,
                           head->Sub().keepAlive};
    if (draft.batch.request.probe) {
        std::lock_guard<std::mutex> guard(head->Sub().progressLock);
        auto& sub = head->Sub();
        if (sub.registrationClosed || Clock::now() >= sub.deadline) { return false; }
        draft.sources.push_back(head);
        sub.probeCompletion = draft.context;
        head->probeState = SliceState::Reserved;
        draft.batch.realIoNum = 1;  // Lab accounting convention. No business IO bytes.
        return true;
    }
    draft.batch.options = task.request.options;
    draft.staging.reserve(limit.limit);
    draft.sources.reserve(std::min(limit.limit, q.items.size()));
    draft.context->results.reserve(limit.limit);
    for (const auto& item : q.items) {
        auto& owner = *item->source.owner;
        auto& sub = item->Sub();
        std::lock_guard<std::mutex> guard(sub.progressLock);
        if (sub.registrationClosed) {
            // Completion may close the head between Front() and this lock.
            // A later task can extend a batch, never start one in its place.
            if (item == head) { return false; }
            continue;
        }
        if (sub.keepAlive || owner.request.command != task.request.command ||
            owner.request.options.queryMode != task.request.options.queryMode ||
            Clock::now() >= sub.deadline) {
            break;
        }
        const auto start = draft.staging.size();
        auto cursor = sub.cursor;
        const bool isolate = cursor < item->isolateThrough;
        if (isolate && start != 0) { break; }
        const auto takeLimit = isolate ? 1 : limit.limit;
        while (cursor < sub.originalIndices.size() && draft.staging.size() < takeLimit) {
            const auto& io = owner.io[sub.originalIndices[cursor]];
            if (draft.staging.empty()) { draft.batch.kvns = io.kvns; }
            if (io.kvns != draft.batch.kvns) { break; }
            draft.staging.push_back(io);
            ++cursor;
        }
        if (cursor == sub.cursor) { break; }
        sub.batchSlices.push_back({{draft.context, start, sub.cursor, cursor - sub.cursor},
                                   SliceState::Reserved});
        draft.sources.push_back(item);
        if (cursor != sub.originalIndices.size() || draft.staging.size() == takeLimit) { break; }
    }
    draft.batch.realIoNum = draft.staging.size();
    draft.batch.io = {draft.staging.data(), draft.staging.size()};
    draft.context->results.resize(draft.staging.size());
    return !draft.sources.empty();
}

void Worker::State::ApplySubmission(Cursor& c, Draft& draft, const SubmitResult& result)
{
    const bool grouped = result.state == SubmitState::Grouped;
    const bool invalid = (result.state == SubmitState::RolledBack &&
                          result.status.code != StatusCode::RESOURCE_BUSY) ||
                         result.state == SubmitState::Unknown;
    const auto code = result.status.ok() ? StatusCode::INTERNAL_ERROR : result.status.code;
    for (const auto& item : draft.sources) {
        auto& sub = item->Sub();
        std::lock_guard<std::mutex> guard(sub.progressLock);
        if (sub.keepAlive) {
            if (grouped) {
                item->probeState = SliceState::Grouped;
                sub.registrationClosed = true;
            } else {
                sub.probeCompletion.reset();
                item->probeState.reset();
                if (invalid || result.state == SubmitState::SkipProbe) { sub.registrationClosed = true; }
            }
            continue;
        }
        auto& reserved = sub.batchSlices.back();
        if (grouped) {
            reserved.state = SliceState::Grouped;
            sub.cursor += reserved.slice.count;
            sub.retryTime = 0;
            item->rechecking = false;
            sub.registrationClosed = sub.cursor == sub.originalIndices.size();
        } else {
            // The cursor still points at the first unaccepted IO.
            const auto count = reserved.slice.count;
            sub.batchSlices.pop_back();
            if (invalid && result.state == SubmitState::RolledBack && draft.batch.realIoNum > 1) {
                // Lab fallback: the preflight error lacks an offending index.
                // Isolate only this rejected prefix. It never entered a group.
                item->isolateThrough = sub.cursor + count;
            } else if (invalid) {
                for (std::size_t i = 0; i < count; ++i) {
                    auto dst = sub.originalIndices[sub.cursor++];
                    item->source.owner->result.entryStatus[dst] = Status{code, {}};
                }
                sub.registrationClosed = sub.cursor == sub.originalIndices.size();
            }
        }
    }
    if (!grouped) {
        c.grouped.erase(draft.context.get());
        if (result.state == SubmitState::NoPath) { NoPath(c, draft.sources.front()); }
    }
    ApplyFlush(c, result.priorFlush);
    ApplyFlush(c, result.flush);
}

void Worker::State::ApplyFlush(Cursor& c, const FlushReport& report)
{
    if (report.state != FlushState::HandedOff && report.state != FlushState::Reverted) { return; }
    for (const auto& batch : report.affected) {
        auto group = c.grouped.find(batch.get());
        if (group == c.grouped.end()) { continue; }
        if (report.state == FlushState::Reverted) {
            // The pipeline withdrew every reservation. No provider call, no WR
            // result and no additional credits to release. Never re-read the IO.
            const auto code = report.status.ok() ? StatusCode::IO_ERROR : report.status.code;
            for (auto& result : batch->results) { result.code = code; }
            batch->commandStatus = code;
            batch->writersStopped.store(true, std::memory_order_release);
            batch->completed.store(true, std::memory_order_release);
        }
        const auto terminal = report.state == FlushState::Reverted ? SliceState::Reverted
                                                                    : SliceState::HandedOff;
        for (const auto& item : group->second) {
            auto& sub = item->Sub();
            std::lock_guard<std::mutex> guard(sub.progressLock);
            if (sub.keepAlive) {
                item->probeState = terminal;
            } else {
                for (auto& pendingSlice : sub.batchSlices) {
                    if (pendingSlice.slice.batch == batch) {
                        pendingSlice.state = terminal;
                        break;
                    }
                }
            }
        }
        c.grouped.erase(group);
    }
}

bool Worker::State::Visit(Cursor& c, NodeQueue& q)
{
    ItemRef head;
    {
        std::lock_guard<std::mutex> guard(q.lock);
        if (!q.deleting) { head = Front(q); }
    }
    if (!head) { return false; }
    auto& sub = head->Sub();
    if (!sub.keepAlive && (!c.curTask || head->source.owner != c.curTask->task)) { return false; }
    const PathRequest request{q.node, sub.keepAlive ? Command::KeepAlive :
                              head->source.owner->request.command, sub.keepAlive};
    auto limit = c.pipeline->GetBatchLimit(request);
    if (limit.error || limit.availability == Availability::StaleProbe) {
        std::lock_guard<std::mutex> guard(sub.progressLock);
        if (!sub.registrationClosed) {
            CloseTail(head->source, limit.error ? limit.error->code : StatusCode::CONNECTION_ERROR);
        }
        return true;
    }
    if (limit.availability == Availability::NoPath) {
        NoPath(c, head);
        return false;
    }
    if (limit.availability != Availability::Ready || !limit.limit) {
        head->rechecking = false;
        return false;
    }
    Draft draft;
    try {
        if (!PrepareSlices(q, head, limit, draft)) {
            c.pipeline->CancelSelection();
            return false;
        }
        c.grouped.emplace(draft.context.get(), draft.sources);
    } catch (const std::bad_alloc&) {
        c.pipeline->CancelSelection();
        // No pipeline ownership yet. Undo every pre-registration, including
        // those of later Tasks, and leave their cursors unchanged.
        for (const auto& item : draft.sources) {
            auto& source = item->Sub();
            std::lock_guard<std::mutex> guard(source.progressLock);
            if (source.keepAlive) {
                source.probeCompletion.reset();
                item->probeState.reset();
            } else {
                source.batchSlices.pop_back();
            }
        }
        return false;
    }
    auto result = c.pipeline->SubmitBatch(draft.batch, draft.context);
    if (result.state != SubmitState::NoPath) { head->rechecking = false; }
    ApplySubmission(c, draft, result);
    return result.state == SubmitState::Grouped || result.state == SubmitState::SkipProbe;
}

void Worker::State::FinishRound(Cursor& c, bool canContinuePacking)
{
    if (canContinuePacking || c.grouped.empty()) { return; }
    ApplyFlush(c, c.pipeline->Flush(FlushReason::NoPackableIoAfterRound));
}

void Worker::State::WorkerLooper(WorkerId id)
{
    auto& c = workers[id];
    std::shared_ptr<const Cursor::QueueList> observed;
    while (!stopping.load()) {
        TaskRef head = scheduler->FrontSendTask();
        if (!head) {
            c.curTask.reset();
        } else if (!c.curTask || c.curTask->task != head) {
            c.curTask.emplace();
            c.curTask->task = head;
        }
        auto& round = c.subTaskQueueList;
        auto published = std::atomic_load_explicit(&c.assigned, std::memory_order_acquire);
        if (published != observed) {
            observed = std::move(published);
            round = *observed;
            std::shuffle(round.begin(), round.end(), c.random);
        }
        if (!round.empty()) {
            const auto first = std::uniform_int_distribution<std::size_t>(0, round.size() - 1)(c.random);
            std::rotate(round.begin(), round.begin() + first, round.end());
            if (c.curTask) {
                auto& errors = c.curTask->errorNodeIds;
                if (!errors.empty()) {
                    std::stable_partition(round.begin(), round.end(), [&](const auto& q) {
                        return std::find(errors.begin(), errors.end(), q->node) != errors.end();
                    });
                    errors.clear();
                }
                c.curTask->headNodeId = round.front()->node;
            }
        }
        bool progress = false;
        for (auto& q : round) {
            if (stopping.load()) { break; }
            progress |= Visit(c, *q);
        }
        if (head && head->dispatchClosed && scheduler->TryRetireHead(head)) {
            c.curTask.reset();
            progress = true;
        }
        if (c.curTask) { c.curTask->needReScan = progress; }
        FinishRound(c, progress);
        if (!progress) { Pause(); }
    }
    // No more input is admitted. Nonempty groups still require a flush report.
    FinishRound(c, false);
}

void Worker::State::Backfill(SubTaskRef source, const BatchSlice& slice)
{
    auto& owner = *source.owner;
    const auto& indices = owner.subTasks[source.index]->originalIndices;
    auto& result = owner.result;
    for (std::size_t i = 0; i < slice.count; ++i) {
        auto dst = indices[slice.subTaskStart + i];
        auto src = slice.batchStart + i;
        if (src >= slice.batch->results.size()) {
            result.entryStatus[dst] = Status{StatusCode::INTERNAL_ERROR, {}};
            continue;
        }
        const auto& io = slice.batch->results[src];
        auto code = io.code;
        if (code == StatusCode::IN_PROGRESS) {
            code = slice.batch->commandStatus;
            if (code == StatusCode::IN_PROGRESS || code == StatusCode::OK) {
                code = StatusCode::INTERNAL_ERROR;
            }
        }
        result.entryStatus[dst] = Status{code, {}};
        if (result.queryResult && io.exists.has_value()) {
            auto& query = *result.queryResult;
            query.exists[dst] = *io.exists ? 1 : 0;
            if (io.valueSize && dst < query.valueSizes.size()) { query.valueSizes[dst] = *io.valueSize; }
        }
    }
}

void Worker::State::Expire(Item& item, std::vector<BatchRef>& notify)
{
    auto& sub = item.Sub();
    // A draft in SubmitBatch has not yet established whether an IO was sent.
    // Wait for the call to resolve before reporting or closing the cursor.
    bool incomplete = !sub.registrationClosed;
    for (const auto& pending : sub.batchSlices) {
        if (pending.state == SliceState::Reserved) { return; }
        incomplete |= !pending.slice.batch->completed.load(std::memory_order_acquire);
    }
    if (sub.probeCompletion) {
        if (item.probeState == SliceState::Reserved) { return; }
        incomplete |= !sub.probeCompletion->completed.load(std::memory_order_acquire);
    }
    if (!incomplete) { return; }
    auto report = [&](const BatchRef& batch) {
        if (std::none_of(item.reported.begin(), item.reported.end(),
                         [&](const BatchRef& prior) { return batch->SameTimeoutTarget(*prior); })) {
            item.reported.push_back(batch);
            notify.push_back(batch);
        }
    };
    for (const auto& pending : sub.batchSlices) {
        const auto& slice = pending.slice;
        if (slice.batch->completed.load(std::memory_order_acquire)) {
            if (!sub.timedOut) { Backfill(item.source, slice); }
        } else {
            if (!sub.timedOut) {
                for (std::size_t i = 0; i < slice.count; ++i) {
                    auto idx = sub.originalIndices[slice.subTaskStart + i];
                    item.source.owner->result.entryStatus[idx] = Status{StatusCode::TIMEOUT, {}};
                }
            }
            if (pending.state == SliceState::HandedOff) { report(slice.batch); }
        }
    }
    if (sub.probeCompletion && item.probeState == SliceState::HandedOff &&
        !sub.probeCompletion->completed.load(std::memory_order_acquire)) {
        report(sub.probeCompletion);
    }
    sub.timedOut = true;
    CloseTail(item.source, StatusCode::TIMEOUT);
}

bool Worker::State::Collect(Item& item)
{
    auto& sub = item.Sub();
    std::vector<BatchRef> notify;
    bool done = false;
    {
        std::lock_guard<std::mutex> lock(sub.progressLock);
        auto queue = item.queue.lock();
        auto stopped = [](const BatchRef& batch) {
            return batch->writersStopped.load(std::memory_order_acquire);
        };
        auto& waiting = item.waitingForWriters;
        waiting.erase(std::remove_if(waiting.begin(), waiting.end(), stopped), waiting.end());
        if ((item.probeState == SliceState::HandedOff || item.probeState == SliceState::Reverted) &&
            sub.probeCompletion->completed.load() &&
            stopped(sub.probeCompletion)) {
            sub.probeCompletion.reset();
            item.probeState.reset();
        }
        auto& slices = sub.batchSlices;
        slices.erase(std::remove_if(slices.begin(), slices.end(), [&](const PendingSlice& pending) {
            if ((pending.state != SliceState::HandedOff && pending.state != SliceState::Reverted) ||
                !pending.slice.batch->completed.load(std::memory_order_acquire)) { return false; }
            if (!stopped(pending.slice.batch)) { waiting.push_back(pending.slice.batch); }
            if (!sub.timedOut) { Backfill(item.source, pending.slice); }
            return true;
        }), slices.end());

        if (Clock::now() >= sub.deadline) { Expire(item, notify); }
        if (!sub.registrationClosed && (stopping || !queue || queue->deleting)) {
            const bool reserved = item.probeState == SliceState::Reserved ||
                std::any_of(slices.begin(), slices.end(), [](const PendingSlice& s) {
                    return s.state == SliceState::Reserved;
                });
            if (!reserved) {
                CloseTail(item.source, stopping ? StatusCode::CANCELED : StatusCode::CONNECTION_ERROR);
            }
        }
        done = sub.registrationClosed && slices.empty() && waiting.empty() && !sub.probeCompletion;
        if (done) { sub.completionNotified = true; }
    }
    // No callback under queue, registry or progress locks.
    for (const auto& batch : notify) { scheduler->DisconnectTimedOut(batch); }
    if (done && !sub.keepAlive) { scheduler->CompleteSubTask(item.source); }
    return done;
}

void Worker::State::CompletionLooper()
{
    std::list<ItemRef> tracked;
    while (!stopping.load() || outstanding.load() != 0) {
        {
            std::lock_guard<std::mutex> lock(pendingLock);
            tracked.splice(tracked.end(), pending);
        }
        for (auto it = tracked.begin(); it != tracked.end();) {
            if (!Collect(**it)) {
                ++it;
                continue;
            }
            it = tracked.erase(it);
            --outstanding;
        }
        Pause();
    }
}

}  // namespace kv::v21
