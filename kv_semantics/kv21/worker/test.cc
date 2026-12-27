// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "kv21/worker.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <thread>

namespace {
using namespace kv;
using namespace kv::v21;
using namespace std::chrono_literals;

#define REQUIRE(expr) do { if (!(expr)) { \
    std::fprintf(stderr, "worker test failure at line %d: %s\n", __LINE__, #expr); \
    std::abort(); \
} } while (false)

template <typename F>
void Await(F predicate)
{
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!predicate()) {
        REQUIRE(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(100us);
    }
}

struct SchedulerStub final : SchedulerEvents {
    mutable std::mutex lock;
    std::deque<TaskRef> fifo;
    std::atomic<bool> gate{false};
    std::atomic<unsigned> notifications{0};
    std::atomic<unsigned> retired{0};

    TaskRef FrontSendTask() const override
    {
        std::lock_guard<std::mutex> guard(lock);
        return gate.load() && !fifo.empty() ? fifo.front() : TaskRef{};
    }
    bool TryRetireHead(const TaskRef& task) override
    {
        std::lock_guard<std::mutex> guard(lock);
        if (fifo.empty() || task != fifo.front() || !task->dispatchClosed) { return false; }
        for (auto& child : task->subTasks) {
            std::lock_guard<std::mutex> progress(child->progressLock);
            if (!child->registrationClosed && !child->deferredError) { return false; }
        }
        fifo.pop_front();
        ++retired;
        return true;
    }
    void CompleteSubTask(SubTaskRef source) override
    {
        auto& s = *source.owner->subTasks[source.index];
        std::lock_guard<std::mutex> progress(s.progressLock);
        REQUIRE(s.registrationClosed && s.completionNotified && s.batchSlices.empty() && !s.keepAlive);
        REQUIRE(source.owner->remaining.fetch_sub(1) > 0);
        ++notifications;
    }
};

void Reply(const BatchRef& batch, bool stopped = true)
{
    REQUIRE(!batch->completed.load());
    for (std::size_t i = 0; i < batch->results.size(); ++i) {
        batch->results[i] = {StatusCode::OK, (i % 2) == 0, 1000 + i};
    }
    batch->commandStatus = StatusCode::OK;
    batch->completed.store(true);
    if (stopped) { batch->writersStopped.store(true); }
}

struct SenderStub final : BatchSender {
    std::mutex lock;
    std::vector<BatchRef> pending;
    std::vector<BatchRef> sent;
    std::vector<std::vector<std::uint32_t>> inputs;
    std::atomic<Availability> available{Availability::Ready};
    mutable std::atomic<unsigned> lookups{0};
    std::atomic<NodeId> pressureNode{0};
    NodeCredits* credits{};
    std::vector<NodeId> nodes;
    std::atomic<bool> holdSelection{false}, paused{false};
    std::atomic<unsigned> canceled{0};
    std::atomic<unsigned> submitted{0};
    std::atomic<unsigned> probes{0};
    std::atomic<unsigned> flushes{0};
    std::size_t limit{32};
    std::atomic<bool> failOnce{false};
    std::atomic<bool> blockAfterFirst{false};
    bool early{};
    bool pendingOnce{};
    bool losePathOnSubmit{};
    std::atomic<bool> holdSeal{false};
    std::optional<std::uint32_t> badOffset;
    NodeId expected{10};

    std::thread::id owner;
    bool selected{};
    std::atomic<unsigned>* destroyed{};
    ~SenderStub() override
    {
        REQUIRE(!selected && pending.empty());
        if (destroyed) { ++*destroyed; }
    }
    void CheckOwner()
    {
        if (owner == std::thread::id{}) { owner = std::this_thread::get_id(); }
        REQUIRE(owner == std::this_thread::get_id());
    }
    void CancelSelection() noexcept override
    {
        CheckOwner();
        REQUIRE(selected);
        selected = false;
        ++canceled;
    }
    Availability HasAvailableConnection(const PathRequest& request) const override
    {
        REQUIRE(request.node % 2 == expected % 2);
        ++lookups;
        if (request.node == pressureNode) { return Availability::NoCredit; }
        return available.load();
    }
    BatchLimit GetBatchLimit(const PathRequest& request) override
    {
        REQUIRE(request.node % 2 == expected % 2);
        CheckOwner();
        REQUIRE(!selected);
        const auto status = available.load();
        selected = status == Availability::Ready;
        if (selected && holdSelection) {
            paused = true;
            Await([&] { return !holdSelection; });
        }
        return {status, selected ? limit : 0, std::nullopt};
    }
    SubmitResult SubmitBatch(const SubBatch& batch, const BatchRef& ref) override
    {
        ++submitted;
        CheckOwner();
        REQUIRE(selected);
        selected = false;
        REQUIRE(ref->results.size() == batch.io.size);
        if (losePathOnSubmit) {
            return {SubmitState::NoPath, Status::Error(StatusCode::CONNECTION_ERROR, "path lost"), {}};
        }
        if (failOnce.exchange(false)) {
            return {SubmitState::RolledBack, Status::Error(StatusCode::RESOURCE_BUSY, "ring full"), {}};
        }
        if (batch.request.probe) {
            REQUIRE(batch.realIoNum == 1 && batch.io.size == 0);
            REQUIRE(batch.request.command == Command::KeepAlive);
            REQUIRE(batch.request.probe->target.qpId == 2);
            ++probes;
        } else {
            REQUIRE(batch.realIoNum > 0 && batch.realIoNum == batch.io.size && batch.realIoNum <= limit);
        }
        for (std::size_t i = 0; i < batch.io.size; ++i) {
            if (badOffset && *badOffset == batch.io.data[i].offset) {
                return {SubmitState::RolledBack,
                        Status::Error(StatusCode::BUFFER_NOT_REGISTERED, "MR injected"), {}};
            }
        }
        std::lock_guard<std::mutex> guard(lock);
        inputs.emplace_back();
        for (std::size_t i = 0; i < batch.io.size; ++i) {
            REQUIRE(batch.io.data[i].kvns == batch.kvns);
            inputs.back().push_back(batch.io.data[i].offset);
        }
        REQUIRE(credits->AddNodeWQE(batch.request.node, 1).ok());
        nodes.push_back(batch.request.node);
        pending.push_back(ref);
        if (blockAfterFirst.exchange(false)) { available = Availability::NoCredit; }
        SubmitResult out{SubmitState::Grouped, Status::OK(), {}};
        if (early) {
            REQUIRE(credits->ReduceNodeWQE(batch.request.node, 1).ok());
            Reply(ref);
            out.flush = Drain();
        }
        return out;
    }
    FlushReport Flush(FlushReason reason) override
    {
        CheckOwner();
        REQUIRE(!selected && reason == FlushReason::NoPackableIoAfterRound);
        std::lock_guard<std::mutex> guard(lock);
        REQUIRE(!pending.empty());
        return Drain();
    }
    FlushReport Drain()
    {
        ++flushes;
        FlushReport report;
        if (pendingOnce || holdSeal) {
            pendingOnce = false;
            report.state = FlushState::Pending;
            report.status = Status::Error(StatusCode::RESOURCE_BUSY, "injected pending seal");
            return report;
        }
        report.affected.swap(pending);
        report.state = FlushState::HandedOff;
        sent.insert(sent.end(), report.affected.begin(), report.affected.end());
        return report;
    }
    void Respond(std::size_t index, bool stopped = true)
    {
        std::lock_guard<std::mutex> guard(lock);
        REQUIRE(credits->ReduceNodeWQE(nodes.at(index), 1).ok());
        Reply(sent.at(index), stopped);
    }
    BatchRef Sent(std::size_t index)
    {
        std::lock_guard<std::mutex> guard(lock);
        return index < sent.size() ? sent[index] : nullptr;
    }
};

TaskRef MakeTask(TaskId id, std::size_t count, NodeId node = 10, KvnsId ns = 7)
{
    auto task = std::make_shared<Task>();
    task->taskId = id;
    task->request.command = Command::Load;
    task->request.options.queryMode = QueryMode::PREFIX;
    task->remaining = 1;
    auto child = std::make_unique<SubTask>();
    child->nodeId = node;
    for (std::size_t i = 0; i < count; ++i) {
        task->io.push_back(ResolvedIo{ns, {}, {}, static_cast<std::uint32_t>(id * 100 + i)});
        task->result.entryStatus.push_back(Status{StatusCode::IN_PROGRESS, {}});
        child->originalIndices.push_back(i);
    }
    task->subTasks.push_back(std::move(child));
    return task;
}

SnapshotRef View(std::initializer_list<NodeId> nodes)
{
    auto snapshot = std::make_shared<Snapshot>();
    for (auto node : nodes) { snapshot->view.nodeViews[node].nodeId = node; }
    return snapshot;
}

struct Fixture {
    SchedulerStub scheduler;
    std::atomic<unsigned> destroyed{0};
    std::unique_ptr<SenderStub> first{std::make_unique<SenderStub>()};
    std::unique_ptr<SenderStub> second{std::make_unique<SenderStub>()};
    SenderStub& a{*first};  // Observe only until Stop succeeds.
    SenderStub& b{*second};
    Worker worker;

    explicit Fixture(int maxNodes = 32, std::chrono::milliseconds timeout = 30s)
    {
        b.expected = 11;
        IoLimits limits{};
        limits.sendCores = 1;
        limits.workersPerCore = 2;
        limits.batchIo = 32;
        limits.ioSendTimeout = timeout;
        limits.maxInflightNode = maxNodes;
        a.credits = b.credits = &worker;
        a.destroyed = b.destroyed = &destroyed;
        std::vector<std::unique_ptr<BatchSender>> pipes;
        pipes.push_back(std::move(first));
        pipes.push_back(std::move(second));
        REQUIRE(worker.Start(limits, scheduler, std::move(pipes)).ok());
        REQUIRE(!first && !second && destroyed == 0);
        REQUIRE(worker.NotifyViewUpdate(View({10, 11})).ok());
    }
    void Queue(const TaskRef& task)
    {
        if (!task->subTasks[0]->keepAlive) {
            std::lock_guard<std::mutex> guard(scheduler.lock);
            scheduler.fifo.push_back(task);
        }
        std::vector<EnqueueOutcome> accepted(task->subTasks.size());
        REQUIRE(worker.AddSubTasks(task, {accepted.data(), accepted.size()}).ok());
        for (auto& item : accepted) { REQUIRE(item.status.ok()); }
        task->dispatchClosed = true;
    }
    void Stop()
    {
        Await([&] { return worker.Stop().ok(); });
        REQUIRE(destroyed == 2);
        REQUIRE(worker.Stop().ok() && destroyed == 2);
    }
};

void EnqueueAndNotify()
{
    Fixture f;
    auto task = MakeTask(1, 2);
    task->subTasks[0]->originalIndices = {0};
    task->subTasks.emplace_back(std::make_unique<SubTask>());
    task->subTasks[1]->nodeId = 99;
    task->subTasks[1]->originalIndices = {1};
    {
        std::lock_guard<std::mutex> guard(f.scheduler.lock);
        f.scheduler.fifo.push_back(task);
    }
    EnqueueOutcome out[2];
    REQUIRE(f.worker.AddSubTasks(task, {out, 2}).code == StatusCode::PARTIAL_FAILED);
    REQUIRE(out[0].status.ok() && out[1].status.code == StatusCode::NOT_FOUND);
    REQUIRE(out[1].index == 1);
    task->subTasks[1]->registrationClosed = true;  // Rejected item stays with producer.
    task->dispatchClosed = true;
    f.scheduler.gate = true;
    Await([&] { return f.a.Sent(0) != nullptr; });
    f.a.Respond(0);
    Await([&] { return f.scheduler.notifications == 1; });
    REQUIRE(f.a.submitted == 1 && !f.b.submitted);
    f.Stop();
}

void InvalidPipelineTransfer()
{
    Worker worker;
    SchedulerStub scheduler;
    std::atomic<unsigned> destroyed{0};
    IoLimits limits{};
    limits.sendCores = 1;
    limits.workersPerCore = 2;
    limits.batchIo = 32;
    auto first = std::make_unique<SenderStub>();
    first->destroyed = &destroyed;
    std::vector<std::unique_ptr<BatchSender>> pipes;
    pipes.push_back(std::move(first));
    pipes.push_back(nullptr);
    auto rc = worker.Start(limits, scheduler, std::move(pipes));
    REQUIRE(rc.code == StatusCode::INVALID_ARGUMENT && destroyed == 1);
    REQUIRE(worker.Stop().ok() && destroyed == 1);
}

void ClosedDuringSelection()
{
    Fixture f;
    auto first = MakeTask(1, 1);
    auto next = MakeTask(2, 1);
    f.a.holdSelection = true;
    f.Queue(first);
    f.scheduler.gate = true;
    Await([&] { return f.a.paused.load(); });
    REQUIRE(f.worker.NotifyViewUpdate(View({11})).ok());
    Await([&] { return f.scheduler.notifications == 1; });
    REQUIRE(first->result.entryStatus.front().code == StatusCode::CONNECTION_ERROR);
    REQUIRE(f.worker.NotifyViewUpdate(View({10, 11})).ok());
    f.Queue(next);
    f.a.holdSelection = false;
    Await([&] { return f.a.Sent(0) != nullptr; });
    REQUIRE(f.a.canceled == 1 && f.a.lookups == 2 && f.a.submitted == 1);
    {
        std::lock_guard<std::mutex> guard(f.a.lock);
        REQUIRE(f.a.inputs.at(0).size() == 1 && f.a.inputs.at(0).front() == 200);
    }
    f.a.Respond(0);
    Await([&] { return f.scheduler.notifications == 2; });
    f.Stop();
}

void ReverseSlices()
{
    Fixture f;
    auto a = MakeTask(1, 12);
    auto b = MakeTask(2, 40);
    std::swap(b->subTasks[0]->originalIndices[20], b->subTasks[0]->originalIndices[37]);
    for (auto& task : {a, b}) {
        task->request.command = Command::Exist;
        auto& query = task->result.queryResult.emplace();
        query.exists.resize(task->io.size());
        query.valueSizes.resize(task->io.size());
        f.Queue(task);
    }
    f.scheduler.gate = true;
    Await([&] { return f.a.Sent(1) != nullptr; });
    auto x = f.a.Sent(0);
    auto y = f.a.Sent(1);
    REQUIRE(x->results.size() == 32 && y->results.size() == 20);
    {
        std::lock_guard<std::mutex> guard(f.a.lock);
        REQUIRE(f.a.inputs[0][0] == 100 && f.a.inputs[0][12] == 200 && f.a.inputs[1][0] == 237);
    }
    f.a.Respond(1, false);  // Available to Backfill before the WR group can be released.
    Await([&] {
        std::lock_guard<std::mutex> guard(b->subTasks[0]->progressLock);
        return b->result.entryStatus[37].code == StatusCode::OK;
    });
    REQUIRE(f.scheduler.notifications == 0);
    f.a.Respond(0);
    Await([&] { return f.scheduler.notifications == 1; });
    REQUIRE(a->remaining == 0 && b->remaining == 1);
    y->writersStopped = true;
    Await([&] { return f.scheduler.notifications == 2; });
    REQUIRE(b->result.queryResult->exists[37] == 1 && b->result.queryResult->valueSizes[37] == 1000);
    REQUIRE(b->result.queryResult->valueSizes[0] == 1012 && b->result.queryResult->valueSizes[20] == 1017);
    REQUIRE(a->result.queryResult->valueSizes[11] == 1011);
    REQUIRE(f.a.submitted == 2 && a->subTasks[0]->batchSlices.empty());
    f.Stop();
}

void SharedHead()
{
    Fixture f;
    f.b.available = Availability::NoCredit;
    auto a = MakeTask(1, 13);
    a->subTasks[0]->originalIndices.pop_back();
    a->subTasks.emplace_back(std::make_unique<SubTask>());
    a->subTasks[1]->nodeId = 11;
    a->subTasks[1]->originalIndices = {12};
    a->remaining = 2;
    auto b = MakeTask(2, 40);
    f.Queue(a);
    f.Queue(b);
    f.scheduler.gate = true;
    Await([&] { return f.a.Sent(0) && f.b.lookups > 2; });
    REQUIRE(f.a.Sent(0)->results.size() == 32);
    REQUIRE(!f.a.Sent(1) && !f.scheduler.retired);
    f.b.available = Availability::Ready;
    Await([&] { return f.a.Sent(1) && f.b.Sent(0); });
    REQUIRE(f.a.Sent(1)->results.size() == 20 && f.b.Sent(0)->results.size() == 1);
    REQUIRE(!f.scheduler.notifications);
    f.a.Respond(0);
    f.a.Respond(1);
    REQUIRE(f.a.owner != f.b.owner);
    f.b.Respond(0);
    Await([&] { return f.scheduler.notifications == 3; });
    REQUIRE(!a->subTasks[1]->deferredError);
    f.Stop();
}

void ConcurrentCompletion()
{
    Fixture f;
    f.a.early = f.b.early = true;
    std::vector<TaskRef> tasks;
    constexpr std::size_t taskCount = 96;
    for (TaskId id = 1; id <= taskCount; ++id) {
        auto task = MakeTask(id, 34);
        auto& left = *task->subTasks.front();
        auto right = std::make_unique<SubTask>();
        left.originalIndices.clear();
        right->nodeId = 11;
        for (std::size_t i = 0; i < 34; ++i) {
            (i % 2 == 0 ? left.originalIndices : right->originalIndices).push_back(i);
        }
        task->subTasks.emplace_back(std::move(right));
        task->remaining = 2;
        f.Queue(task);
        tasks.push_back(std::move(task));
    }
    f.scheduler.gate = true;
    Await([&] { return f.scheduler.notifications == 2 * taskCount && f.scheduler.retired == taskCount; });
    for (const auto& task : tasks) {
        REQUIRE(task->remaining == 0);
        for (const auto& v : task->result.entryStatus) { REQUIRE(v.ok()); }
    }
    for (auto sender : {&f.a, &f.b}) {
        std::lock_guard<std::mutex> guard(sender->lock);
        REQUIRE(sender->sent.size() == 51);  // 96 * 17 / 32 on each node
        std::size_t io = 0;
        for (const auto& command : sender->inputs) {
            for (const auto offset : command) {
                REQUIRE(offset == (1 + io / 17) * 100 + 2 * (io % 17) + (sender == &f.b ? 1 : 0));
                ++io;
            }
        }
        REQUIRE(io == taskCount * 17);
    }
    f.Stop();
}

void SubmissionFaults()
{
    {
        Fixture f;
        f.a.failOnce = true;
        f.a.early = true;
        auto a = MakeTask(3, 2);
        auto b = MakeTask(4, 3, 10, 8);
        f.Queue(a);
        f.Queue(b);
        f.scheduler.gate = true;
        Await([&] { return f.scheduler.notifications == 2; });
        REQUIRE(f.a.submitted == 3 && f.a.Sent(0)->results.size() == 2);
        REQUIRE(a->result.entryStatus[1].ok() && b->result.entryStatus[2].ok());
        f.Stop();
    }
    {
        Fixture f;
        f.a.badOffset = 101;
        f.a.limit = 4;
        f.a.early = true;
        auto a = MakeTask(1, 3);
        auto b = MakeTask(2, 3);
        f.Queue(a);
        f.Queue(b);
        f.scheduler.gate = true;
        Await([&] { return f.scheduler.notifications == 2; });
        REQUIRE(a->result.entryStatus[1].code == StatusCode::BUFFER_NOT_REGISTERED);
        REQUIRE(a->result.entryStatus[0].ok() && a->result.entryStatus[2].ok());
        for (const auto& v : b->result.entryStatus) { REQUIRE(v.ok()); }
        REQUIRE(f.a.submitted == 6 && f.a.Sent(3)->results.size() == 2);
        f.Stop();
    }
    {
        Fixture f;
        f.a.pendingOnce = true;
        auto a = MakeTask(1, 3);
        f.Queue(a);
        f.scheduler.gate = true;
        Await([&] { return f.a.Sent(0) != nullptr; });
        REQUIRE(f.a.submitted == 1 && f.a.flushes == 2 && !f.scheduler.notifications);
        f.a.Respond(0);
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(a->result.entryStatus[2].ok());
        f.Stop();
    }
    {
        Fixture f(1, 10ms);
        f.a.available = Availability::NoPath;
        auto a = MakeTask(1, 1);
        f.Queue(a);
        f.scheduler.gate = true;
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(f.a.lookups >= 2 && !f.a.submitted);
        REQUIRE(a->result.entryStatus[0].code == StatusCode::TIMEOUT);
        f.Stop();
    }
}

void ProbeOnly()
{
    Fixture f;
    auto a = MakeTask(0, 0);
    a->subTasks[0]->keepAlive = Probe{10, {41, 2}};
    std::weak_ptr<Task> held = a;
    f.Queue(a);
    a.reset();
    Await([&] { return f.a.Sent(0) != nullptr; });
    REQUIRE(f.a.probes == 1 && !held.expired());
    f.a.Respond(0);
    Await([&] { return held.expired(); });
    auto b = MakeTask(0, 0);
    b->subTasks[0]->keepAlive = Probe{10, {41, 2}};
    f.a.available = Availability::StaleProbe;
    held = b;
    f.Queue(b);
    b.reset();
    Await([&] { return held.expired(); });
    REQUIRE(!f.scheduler.notifications && f.a.probes == 1);
    f.Stop();
}

void DeleteAndDrain()
{
    {
        Fixture f;
        f.a.limit = 1;
        f.a.blockAfterFirst = true;
        auto a = MakeTask(8, 2);
        f.Queue(a);
        f.scheduler.gate = true;
        Await([&] { return f.a.Sent(0) && f.a.lookups > 1; });
        REQUIRE(f.worker.NotifyViewUpdate(View({11})).ok());
        REQUIRE(f.worker.NotifyViewUpdate(View({10, 11})).ok());
        f.a.Respond(0);
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(f.a.submitted == 1 && a->result.entryStatus[0].ok());
        REQUIRE(a->result.entryStatus[1].code == StatusCode::CONNECTION_ERROR);
        f.Stop();
    }
    {
        Fixture f(1, 1ms);
        auto a = MakeTask(8, 2);
        auto b = MakeTask(9, 4);
        f.Queue(a);
        f.Queue(b);
        f.scheduler.gate = true;
        Await([&] { return f.a.Sent(0) != nullptr; });
        auto batch = f.a.Sent(0);
        REQUIRE(batch->results.size() == 6);
        std::this_thread::sleep_for(4ms);  // No elapsed SubTask timeout.
        f.a.Respond(0, false);
        REQUIRE(f.worker.Stop().code == StatusCode::RESOURCE_BUSY);
        REQUIRE(f.destroyed == 0 && !f.scheduler.notifications);
        batch->writersStopped = true;
        Await([&] { return f.scheduler.notifications == 2; });
        REQUIRE(a->result.entryStatus[0].ok() && b->result.entryStatus[0].ok());
        f.Stop();
    }
}

void NodeCreditsAndRescan()
{
    Fixture f(1, 1ms);
    REQUIRE(!f.worker.AddNodeWQE(10, 1).ok() && !f.worker.ReduceNodeWQE(10, 1).ok());
    REQUIRE(f.worker.NotifyViewUpdate(View({10, 11, 12})).ok());
    // Both nodes belong to one Worker. Three single-IO commands per node.
    f.a.limit = 1;
    auto a = MakeTask(1, 6);
    a->subTasks.front()->originalIndices = {0, 2, 4};
    auto other = std::make_unique<SubTask>();
    other->nodeId = 12;
    other->originalIndices = {1, 3, 5};
    a->subTasks.push_back(std::move(other));
    a->remaining = 2;
    f.Queue(a);
    f.scheduler.gate = true;
    Await([&] { return f.a.Sent(2) != nullptr; });
    NodeId first;
    {
        std::lock_guard<std::mutex> guard(f.a.lock);
        first = f.a.nodes.front();
        REQUIRE(f.a.nodes.size() == 3 && f.a.nodes[1] == first && f.a.nodes[2] == first);
    }
    REQUIRE(!f.worker.ReduceNodeWQE(first, 4).ok());
    f.a.Respond(2);
    f.a.Respond(0);
    std::this_thread::sleep_for(4ms);
    REQUIRE(!f.a.Sent(3) && !f.scheduler.notifications);
    f.a.Respond(1);
    Await([&] { return f.a.Sent(5) != nullptr; });
    REQUIRE(!f.worker.ReduceNodeWQE(first, 1).ok());
    {
        std::lock_guard<std::mutex> guard(f.a.lock);
        for (std::size_t i = 3; i < 6; ++i) { REQUIRE(f.a.nodes[i] != first); }
    }
    for (std::size_t i = 3; i < 6; ++i) { f.a.Respond(i); }
    Await([&] { return f.scheduler.notifications == 2; });
    for (const auto& status : a->result.entryStatus) { REQUIRE(status.ok()); }
    f.Stop();
}

void NodeAdmissionAcrossWorkers()
{
    for (int maxNodes : {1, -1}) {
        Fixture f(maxNodes, 1ms);
        auto a = MakeTask(1, 1);
        auto b = MakeTask(2, 1, 11);
        f.Queue(a);
        f.Queue(b);
        f.scheduler.gate = true;
        Await([&] { return f.a.Sent(0) && f.b.lookups; });
        if (maxNodes == 1) {
            std::this_thread::sleep_for(4ms);
            REQUIRE(!f.b.submitted && !f.scheduler.notifications);
        } else {
            Await([&] { return f.b.Sent(0) != nullptr; });
        }
        f.a.Respond(0);
        Await([&] { return f.b.Sent(0) != nullptr; });
        f.b.Respond(0);
        Await([&] { return f.scheduler.notifications == 2; });
        REQUIRE(a->result.entryStatus[0].ok() && b->result.entryStatus[0].ok());
        f.Stop();
    }
}

void ErrorRecoveryAndPressure()
{
    Fixture f(1, 50ms);
    f.a.available = Availability::NoPath;
    auto a = MakeTask(1, 1);
    auto b = MakeTask(2, 1, 11);
    f.Queue(a);
    f.Queue(b);
    f.scheduler.gate = true;
    Await([&] { return f.b.Sent(0) && f.scheduler.retired == 2; });
    REQUIRE(!f.a.submitted && !f.scheduler.notifications);
    f.a.available = Availability::NoCredit;
    std::this_thread::sleep_for(70ms);
    REQUIRE(!f.a.submitted && !f.scheduler.notifications);
    f.a.available = Availability::Ready;
    f.b.Respond(0);
    Await([&] { return f.a.Sent(0) != nullptr; });
    f.a.Respond(0);
    Await([&] { return f.scheduler.notifications == 2; });
    REQUIRE(a->result.entryStatus[0].ok() && b->result.entryStatus[0].ok());
    f.Stop();
}

void RescanLosesPath()
{
    Fixture f(1, 10ms);
    f.a.limit = 1;
    f.a.blockAfterFirst = true;
    auto a = MakeTask(1, 2);
    f.Queue(a);
    f.scheduler.gate = true;
    Await([&] { return f.a.Sent(0) != nullptr; });
    f.a.available = Availability::NoPath;
    std::this_thread::sleep_for(20ms);
    REQUIRE(!f.scheduler.retired && !f.scheduler.notifications);
    f.a.Respond(0, false);  // WQE is now zero but the response group still has live writers.
    Await([&] {
        std::lock_guard<std::mutex> guard(a->subTasks[0]->progressLock);
        return a->subTasks[0]->registrationClosed;
    });
    REQUIRE(f.a.submitted == 1 && !f.scheduler.notifications);
    f.a.Sent(0)->writersStopped = true;
    Await([&] { return f.scheduler.notifications == 1; });
    REQUIRE(a->result.entryStatus[0].code == StatusCode::TIMEOUT);
    REQUIRE(a->result.entryStatus[1].code == StatusCode::TIMEOUT);
    f.Stop();
}

void LossAtAdmissionAndPendingStop()
{
    {
        Fixture f(1, 5ms);
        f.a.losePathOnSubmit = true;
        auto a = MakeTask(1, 1);
        f.Queue(a);
        f.scheduler.gate = true;
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(f.a.submitted > 1 && !f.a.Sent(0));
        REQUIRE(a->result.entryStatus[0].code == StatusCode::TIMEOUT);
        f.Stop();
    }
    {
        Fixture f(1);
        f.a.holdSeal = true;
        auto a = MakeTask(1, 1);
        f.Queue(a);
        f.scheduler.gate = true;
        Await([&] { return f.a.flushes > 1; });
        REQUIRE(f.worker.Stop().code == StatusCode::RESOURCE_BUSY);
        REQUIRE(!f.scheduler.notifications && f.a.submitted == 1);
        f.a.holdSeal = false;
        Await([&] { return f.a.Sent(0) != nullptr; });
        f.a.Respond(0);
        f.Stop();
        REQUIRE(f.scheduler.notifications == 1 && a->result.entryStatus[0].ok());
    }
}

void PressureDoesNotAgeError()
{
    // Exercise QP pressure and, separately, a ready path blocked by the Node cap.
    for (auto pressure : {Availability::Ready, Availability::NoCredit}) {
        Fixture f(1, 40ms);
        f.a.available = Availability::NoPath;
        auto a = MakeTask(1, 1);
        auto b = MakeTask(2, 1, 11);
        f.Queue(a);
        f.Queue(b);
        f.scheduler.gate = true;
        Await([&] { return f.b.Sent(0) && f.scheduler.retired == 2; });
        f.a.available = pressure;
        const auto checks = f.a.lookups.load();
        Await([&] { return f.a.lookups > checks + 2; });
        std::this_thread::sleep_for(55ms);
        REQUIRE(!f.a.submitted && !f.scheduler.notifications);
        f.a.available = Availability::NoPath;
        const auto retry = f.a.lookups.load();
        Await([&] { return f.a.lookups > retry + 2 || f.scheduler.notifications; });
        {
            std::lock_guard<std::mutex> guard(a->subTasks[0]->progressLock);
            REQUIRE(!a->subTasks[0]->registrationClosed);
        }
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(a->result.entryStatus[0].code == StatusCode::TIMEOUT);
        f.b.Respond(0);
        f.Stop();
    }
}

void SharedErrorClock()
{
    Fixture f(1, 40ms);
    REQUIRE(f.worker.NotifyViewUpdate(View({10, 12})).ok());
    auto a = MakeTask(1, 2);
    a->subTasks.front()->originalIndices = {0};
    auto other = std::make_unique<SubTask>();
    other->nodeId = 12;
    other->originalIndices = {1};
    a->subTasks.push_back(std::move(other));
    a->remaining = 2;
    f.a.available = Availability::NoPath;
    f.Queue(a);
    f.scheduler.gate = true;
    Await([&] { return f.scheduler.retired == 1; });
    f.a.pressureNode = 10;
    Await([&] { return f.scheduler.notifications == 1; });
    REQUIRE(a->result.entryStatus[1].code == StatusCode::TIMEOUT);
    REQUIRE(a->remaining == 1 && !f.a.submitted);
    f.a.available = Availability::Ready;
    f.a.pressureNode = 0;
    Await([&] { return f.a.Sent(0) != nullptr; });
    f.a.Respond(0);
    f.Stop();
    REQUIRE(a->result.entryStatus[0].ok() && f.scheduler.notifications == 2);
}
}  // namespace

int main()
{
    EnqueueAndNotify();
    InvalidPipelineTransfer();
    ClosedDuringSelection();
    ReverseSlices();
    SharedHead();
    ConcurrentCompletion();
    SubmissionFaults();
    ProbeOnly();
    DeleteAndDrain();
    NodeCreditsAndRescan();
    NodeAdmissionAcrossWorkers();
    ErrorRecoveryAndPressure();
    RescanLosesPath();
    LossAtAdmissionAndPendingStop();
    PressureDoesNotAgeError();
    SharedErrorClock();
    std::puts("W01-W16 PASS");
}
