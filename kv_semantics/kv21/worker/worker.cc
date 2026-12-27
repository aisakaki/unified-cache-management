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

Worker::State::InflightNodes::Node Worker::State::InflightNodes::Get(NodeId id) const
{
    if (partitions.empty()) { return {}; }
    auto slot = std::atomic_load(&partitions[id % partitions.size()]);
    if (!slot) { return {}; }
    auto it = slot->find(id);
    return it == slot->end() || !it->second->active.load() ? Node{} : it->second;
}

bool Worker::State::InflightNodes::Allocate(NodeQueue& q, bool blockingAcquire)
{
    const auto id = q.node;
    const auto owner = id % partitions.size();
    // Only this Worker writes retained. A retained node cannot be reaped by
    // the response path, so another batch for it need not enter admission.
    if (auto node = Get(id); node && node->retained) { return !q.deleting; }
    std::unique_lock<std::mutex> lock(admission);
    if (stopping || q.deleting) { return false; }
    if (auto existing = Get(id)) {
        existing->retained = true;
        return true;
    }
    auto room = [&] { return limit == -1 || count.load() < static_cast<std::size_t>(limit); };
    if (!waiters.empty() || !room()) {
        if (!blockingAcquire) { return false; }
        // Only the queue head may take a freed credit. Do not park a Worker
        // with an unflushed group or a rescan capable of releasing a credit.
        waiters.push_back(owner);
        available.wait(lock, [&] {
            return stopping || q.deleting || (waiters.front() == owner && room());
        });
        waiters.erase(std::find(waiters.begin(), waiters.end(), owner));
        available.notify_all();
        if (stopping || q.deleting) { return false; }
    }
    auto slot = std::atomic_load(&partitions[owner]);
    auto next = std::make_shared<Partition>();
    if (slot) {
        for (const auto& pair : *slot) {
            if (pair.second->active) { next->insert(pair); }
        }
    }
    next->emplace(id, std::make_shared<InflightNode>(id));
    ++count;
    std::atomic_store(&partitions[owner], std::shared_ptr<const Partition>(std::move(next)));
    return true;
}

void Worker::State::InflightNodes::Reclaim(const Node& node)
{
    // Caller holds admission. Logical removal immediately hides the record.
    // Rebuild the partition on insertion, never allocate in the response path.
    if (!node->active || node->retained || node->wqeNum.load()) { return; }
    node->active = false;
    --count;
    if (!waiters.empty()) { available.notify_all(); }
}

void Worker::State::InflightNodes::Release(NodeId id)
{
    std::lock_guard<std::mutex> lock(admission);
    if (auto node = Get(id)) {
        node->retained = false;
        Reclaim(node);
    }
}

void Worker::State::InflightNodes::Stop()
{
    std::lock_guard<std::mutex> lock(admission);
    stopping = true;
    available.notify_all();
}

Status Worker::AddNodeWQE(NodeId id, std::size_t amount) noexcept
{
    auto node = state_->inflightNodes.Get(id);
    if (!node) { return {StatusCode::NOT_FOUND, {}}; }
    auto before = node->wqeNum.load();
    do {
        if (!amount || amount > std::numeric_limits<std::size_t>::max() - before) {
            return {StatusCode::INVALID_ARGUMENT, {}};
        }
    } while (!node->wqeNum.compare_exchange_weak(before, before + amount));
    return Status::OK();
}

Status Worker::ReduceNodeWQE(NodeId id, std::size_t amount) noexcept
{
    auto& table = state_->inflightNodes;
    auto node = table.Get(id);
    if (!node) { return {StatusCode::NOT_FOUND, {}}; }
    auto before = node->wqeNum.load();
    do {
        if (!amount || amount > before) { return {StatusCode::INVALID_ARGUMENT, {}}; }
    } while (!node->wqeNum.compare_exchange_weak(before, before - amount));
    if (before == amount) {
        std::lock_guard<std::mutex> lock(table.admission);
        table.Reclaim(node);
    }
    return Status::OK();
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
        !limits.batchIo || limits.ioSendTimeout.count() < 0 ||
        limits.maxInflightNode == 0 || limits.maxInflightNode < -1) {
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
        st.inflightNodes.partitions.assign(pipelines.size(), {});
        st.inflightNodes.limit = limits.maxInflightNode;
        st.inflightNodes.stopping = false;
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
        st.inflightNodes.Stop();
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
    st.inflightNodes.Stop();
    st.wake.notify_all();
    // A pending seal still belongs to the Worker. Never block the caller in
    // join while a producer or a response needs to retry.
    if (st.outstanding.load() != 0) {
        return Status::Error(StatusCode::RESOURCE_BUSY, "waiting for command settlement or stopped writers");
    }
    for (auto& t : st.threads) { t.join(); }
    st.threads.clear();
    if (st.inflightNodes.count.load() != 0) {
        return Status::Error(StatusCode::RESOURCE_BUSY, "waiting for node credits");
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
    // Pair with the wait predicate so a removed queue cannot strand a waiter.
    {
        std::lock_guard<std::mutex> guard(st.inflightNodes.admission);
        st.inflightNodes.available.notify_all();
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
            if (sub->enqueued || sub->registrationClosed) { continue; }
            std::lock_guard<std::mutex> add(st.pendingLock);
            it->second->items.push_back(entry);
            try {
                st.pending.push_back(entry);
            } catch (...) {
                it->second->items.pop_back();
                result.status = Status::Error(StatusCode::INTERNAL_ERROR, "completion registration");
                continue;
            }
            sub->enqueued = true;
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

void Worker::State::ErrorTask::UpdateClock(TimePoint now)
{
    if (pressured.size() == errorNodes.size()) {
        if (!pausedAt) { pausedAt = now; }
    } else if (pausedAt) {
        excluded += now - *pausedAt;
        pausedAt.reset();
    }
}

void Worker::State::ErrorTask::Remove(NodeId id)
{
    if (errorNodes.erase(id)) {
        pressured.erase(id);
        UpdateClock(Clock::now());
    }
}

void Worker::State::RemoveError(Cursor& c, TaskId task, NodeId id)
{
    auto it = c.errorTasks.find(task);
    if (it == c.errorTasks.end()) { return; }
    it->second.Remove(id);
    if (it->second.errorNodes.empty()) { c.errorTasks.erase(it); }
}

void Worker::State::ClearRescan(Cursor& c, TaskId task, NodeId id)
{
    auto it = c.rescanTasks.find(task);
    if (it == c.rescanTasks.end()) { return; }
    it->second.erase(id);
    if (it->second.empty()) { c.rescanTasks.erase(it); }
}

void Worker::State::DropQueue(Cursor& c, NodeId id)
{
    for (auto it = c.errorTasks.begin(); it != c.errorTasks.end();) {
        it->second.Remove(id);
        if (it->second.errorNodes.empty()) { it = c.errorTasks.erase(it); }
        else { ++it; }
    }
    for (auto it = c.rescanTasks.begin(); it != c.rescanTasks.end();) {
        it->second.erase(id);
        if (it->second.empty()) { it = c.rescanTasks.erase(it); }
        else { ++it; }
    }
    inflightNodes.Release(id);
}

void Worker::State::NoPath(Cursor& c, const ItemRef& item)
{
    auto& sub = item->Sub();
    const auto taskId = item->source.owner->taskId;
    std::lock_guard<std::mutex> guard(sub.progressLock);
    if (sub.registrationClosed) { return; }
    if (sub.keepAlive) {
        CloseTail(item->source, StatusCode::CONNECTION_ERROR);
        return;
    }
    if (auto node = inflightNodes.Get(sub.nodeId)) {
        std::lock_guard<std::mutex> lock(inflightNodes.admission);
        if (node->active && node->wqeNum.load() != 0) {
            // Retain the Node, even if all pending WQEs came from a prior
            // Task. Start the error clock only after the last one settles.
            node->retained = true;
            c.rescanTasks[taskId].insert(sub.nodeId);
            return;
        }
    }
    ClearRescan(c, taskId, sub.nodeId);
    const auto now = Clock::now();
    auto& error = c.errorTasks.try_emplace(taskId, now).first->second;
    error.errorNodes.insert(sub.nodeId);
    error.pressured.erase(sub.nodeId);
    error.UpdateClock(now);
    sub.deferredError = true;
    if (now - error.timestamp - error.excluded <= limits.ioSendTimeout) { return; }

    // ErrorTask expiry fails the entire child, including any prefix already
    // backfilled. Keep registered slices alive until their writers stop.
    auto& result = item->source.owner->result;
    for (auto index : sub.originalIndices) {
        result.entryStatus[index] = {StatusCode::TIMEOUT, {}};
        if (result.queryResult) {
            result.queryResult->exists[index] = 0;
            auto& sizes = result.queryResult->valueSizes;
            if (index < sizes.size()) { sizes[index] = 0; }
        }
    }
    item->errorExpired = true;
    sub.cursor = sub.originalIndices.size();
    sub.registrationClosed = true;
    sub.deferredError = false;
    RemoveError(c, taskId, sub.nodeId);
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
        if (sub.registrationClosed) { return false; }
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
            owner.request.options.queryMode != task.request.options.queryMode) {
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
    if (report.state != FlushState::HandedOff) { return; }
    for (const auto& batch : report.affected) {
        auto group = c.grouped.find(batch.get());
        if (group == c.grouped.end()) { continue; }
        for (const auto& item : group->second) {
            auto& sub = item->Sub();
            std::lock_guard<std::mutex> guard(sub.progressLock);
            if (sub.keepAlive) {
                item->probeState = SliceState::HandedOff;
            } else {
                for (auto& pendingSlice : sub.batchSlices) {
                    if (pendingSlice.slice.batch == batch) {
                        pendingSlice.state = SliceState::HandedOff;
                        break;
                    }
                }
            }
        }
        c.grouped.erase(group);
    }
}

bool Worker::State::Visit(Cursor& c, NodeQueue& q, bool blockingAcquire)
{
    ItemRef head;
    {
        std::lock_guard<std::mutex> guard(q.lock);
        if (!q.deleting) { head = Front(q); }
    }
    if (!head) { return false; }
    auto& sub = head->Sub();
    const auto task = head->source.owner->taskId;
    auto error = c.errorTasks.find(task);
    const bool deferred = error != c.errorTasks.end() && error->second.errorNodes.count(q.node);
    auto retry = c.rescanTasks.find(task);
    const bool rescan = retry != c.rescanTasks.end() && retry->second.count(q.node);
    if (!sub.keepAlive && head->source.owner != c.curTask && !deferred && !rescan) { return false; }
    const PathRequest request{q.node, sub.keepAlive ? Command::KeepAlive :
                              head->source.owner->request.command, sub.keepAlive};
    auto available = c.pipeline->HasAvailableConnection(request);
    if (available == Availability::NoPath || available == Availability::StaleProbe) {
        NoPath(c, head);
        // No new credit is requested on an unavailable path.
        auto pending = c.rescanTasks.find(task);
        if (pending == c.rescanTasks.end() || !pending->second.count(q.node)) {
            inflightNodes.Release(q.node);
        }
        return false;
    }
    // A recovered path can still be blocked by QP or instance Node limits.
    // Keep it reachable after FIFO retirement without charging that pressure
    // to an otherwise idle ErrorTask clock.
    if (available != Availability::Ready || !inflightNodes.Allocate(q, blockingAcquire)) {
        if (available == Availability::Ready && !q.deleting && !c.blocked) { c.blocked = &q; }
        if (deferred && (available == Availability::Ready || available == Availability::NoCredit)) {
            error->second.pressured.insert(q.node);
            error->second.UpdateClock(Clock::now());
        }
        return false;
    }
    const bool progress = Pack(c, q, head, request);
    bool retain;
    {
        std::lock_guard<std::mutex> guard(sub.progressLock);
        retain = !sub.registrationClosed && !sub.deferredError && !q.deleting;
    }
    if (retain) {
        c.rescanTasks[task].insert(q.node);
    } else {
        ClearRescan(c, task, q.node);
        inflightNodes.Release(q.node);
    }
    return progress;
}

bool Worker::State::Pack(Cursor& c, NodeQueue& q, const ItemRef& head, const PathRequest& request)
{
    auto& sub = head->Sub();
    auto recovered = [&] {
        if (c.errorTasks.empty()) { return; }
        RemoveError(c, head->source.owner->taskId, q.node);
        std::lock_guard<std::mutex> guard(sub.progressLock);
        sub.deferredError = false;
    };
    auto limit = c.pipeline->GetBatchLimit(request);
    if (limit.error || limit.availability == Availability::StaleProbe) {
        recovered();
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
        recovered();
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
    // A route that repeatedly disappears at the final CM recheck has not
    // recovered. Preserve the first ErrorTask timestamp across these drafts.
    if (result.state != SubmitState::NoPath) { recovered(); }
    ApplySubmission(c, draft, result);
    return result.state == SubmitState::Grouped || result.state == SubmitState::SkipProbe;
}

void Worker::State::FinishRound(Cursor& c, bool canContinuePacking)
{
    if (canContinuePacking || c.grouped.empty()) { return; }
    ApplyFlush(c, c.pipeline->Flush(FlushReason::NoPackableIoAfterRound));
}

bool Worker::State::Rescan(Cursor& c)
{
    // Only revisit nodes with a reservation. Do not consume unrelated new
    // tasks after the rescan has drained the eligible head.
    bool progress = false;
    for (const auto& q : c.subTaskQueueList) {
        while (!stopping && !q->deleting) {
            const bool pending = std::any_of(c.rescanTasks.begin(), c.rescanTasks.end(),
                [&](const auto& pair) { return pair.second.count(q->node); });
            if (!pending || !Visit(c, *q)) { break; }
            progress = true;
        }
    }
    return progress;
}

void Worker::State::WorkerLooper(WorkerId id)
{
    auto& c = workers[id];
    std::shared_ptr<const Cursor::QueueList> observed;
    while (!stopping.load()) {
        TaskRef head = scheduler->FrontSendTask();
        const bool newTask = c.curTask != head;
        c.curTask = head;
        auto& round = c.subTaskQueueList;
        auto published = std::atomic_load_explicit(&c.assigned, std::memory_order_acquire);
        if (published != observed || newTask) {
            for (const auto& q : round) {
                if (q->deleting) { DropQueue(c, q->node); }
            }
            observed = std::move(published);
            if (observed) { round = *observed; }
            std::shuffle(round.begin(), round.end(), c.random);
        }
        if (!c.errorTasks.empty()) {
            std::stable_partition(round.begin(), round.end(), [&](const auto& q) {
                return std::any_of(c.errorTasks.begin(), c.errorTasks.end(),
                    [&](const auto& pair) { return pair.second.errorNodes.count(q->node); });
            });
        }
        if (!round.empty()) { c.headNodeId = round.front()->node; }
        c.blocked = nullptr;
        bool progress = false;
        for (auto& q : round) {
            if (stopping.load()) { break; }
            c.tailNodeId = q->node;
            progress |= Visit(c, *q);
        }
        if (!stopping && c.blocked && !c.rescanTasks.empty()) {
            progress |= Rescan(c);
            auto blocked = c.blocked;
            c.blocked = nullptr;
            progress |= Visit(c, *blocked);
        }
        if (head && head->dispatchClosed && scheduler->TryRetireHead(head)) {
            c.curTask.reset();
            progress = true;
        }
        FinishRound(c, progress);
        if (!progress && !stopping && c.blocked && c.rescanTasks.empty() &&
            c.errorTasks.empty() && c.grouped.empty()) {
            // Parking before a full idle round could deadlock against a WQE
            // still in this Worker's own partial group.
            progress = Visit(c, *c.blocked, true);
        }
        if (!progress) { Pause(); }
    }
    for (const auto& q : c.subTaskQueueList) { DropQueue(c, q->node); }
    // A pending seal retains ownership. Never fabricate a local completion.
    while (!c.grouped.empty()) {
        FinishRound(c, false);
        if (!c.grouped.empty()) { Pause(); }
    }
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

bool Worker::State::Collect(Item& item)
{
    auto& sub = item.Sub();
    bool done = false;
    {
        std::lock_guard<std::mutex> lock(sub.progressLock);
        auto queue = item.queue.lock();
        auto stopped = [](const BatchRef& batch) {
            return batch->writersStopped.load(std::memory_order_acquire);
        };
        auto& waiting = item.waitingForWriters;
        waiting.erase(std::remove_if(waiting.begin(), waiting.end(), stopped), waiting.end());
        if (item.probeState == SliceState::HandedOff &&
            sub.probeCompletion->completed.load() &&
            stopped(sub.probeCompletion)) {
            sub.probeCompletion.reset();
            item.probeState.reset();
        }
        auto& slices = sub.batchSlices;
        slices.erase(std::remove_if(slices.begin(), slices.end(), [&](const PendingSlice& pending) {
            if (pending.state != SliceState::HandedOff ||
                !pending.slice.batch->completed.load(std::memory_order_acquire)) { return false; }
            if (!stopped(pending.slice.batch)) { waiting.push_back(pending.slice.batch); }
            if (!item.errorExpired) { Backfill(item.source, pending.slice); }
            return true;
        }), slices.end());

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
