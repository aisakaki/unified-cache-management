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
    std::atomic<unsigned> disconnects{0};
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
            if (!child->registrationClosed) { return false; }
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
    Status DisconnectTimedOut(const BatchRef& batch) override
    {
        REQUIRE(batch && !batch->results.empty());
        ++disconnects;
        return Status::OK();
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
    std::atomic<unsigned> lookups{0};
    std::atomic<bool> holdSelection{false}, paused{false};
    std::atomic<unsigned> canceled{0};
    std::atomic<unsigned> submitted{0};
    std::atomic<unsigned> probes{0};
    std::atomic<unsigned> flushes{0};
    std::size_t limit{32};
    std::atomic<bool> failOnce{false};
    std::atomic<bool> blockAfterFirst{false};
    bool early{};
    bool revert{};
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
    BatchLimit GetBatchLimit(const PathRequest& request) override
    {
        REQUIRE(request.node == expected);
        ++lookups;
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
        pending.push_back(ref);
        if (blockAfterFirst.exchange(false)) { available = Availability::NoCredit; }
        SubmitResult out{SubmitState::Grouped, Status::OK(), {}};
        if (early) {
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
        report.affected.swap(pending);
        if (revert) {
            report.state = FlushState::Reverted;
            report.status = Status::Error(StatusCode::IO_ERROR, "injected before send");
        } else {
            report.state = FlushState::HandedOff;
            sent.insert(sent.end(), report.affected.begin(), report.affected.end());
        }
        return report;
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

    Fixture()
    {
        b.expected = 11;
        IoLimits limits{};
        limits.sendCores = 1;
        limits.workersPerCore = 2;
        limits.batchIo = 32;
        limits.subTaskTimeout = 30s;
        limits.pathRetryLimit = 2;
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

void AdvanceDeadline(SubTask& sub)
{
    std::lock_guard<std::mutex> guard(sub.progressLock);
    REQUIRE(sub.deadline > std::chrono::steady_clock::now());
    sub.deadline = std::chrono::steady_clock::now() - 1ms;
}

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
    Reply(f.a.Sent(0));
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
    f.Queue(next);
    f.scheduler.gate = true;
    Await([&] { return f.a.paused.load(); });
    AdvanceDeadline(*first->subTasks.front());
    Await([&] { return f.scheduler.notifications == 1; });
    REQUIRE(first->result.entryStatus.front().code == StatusCode::TIMEOUT);
    f.a.holdSelection = false;
    Await([&] { return f.a.Sent(0) != nullptr; });
    REQUIRE(f.a.canceled == 1 && f.a.lookups == 2 && f.a.submitted == 1);
    {
        std::lock_guard<std::mutex> guard(f.a.lock);
        REQUIRE(f.a.inputs.at(0).size() == 1 && f.a.inputs.at(0).front() == 200);
    }
    Reply(f.a.Sent(0));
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
    Reply(y, false);  // Available to Backfill before the WR group can be released.
    Await([&] {
        std::lock_guard<std::mutex> guard(b->subTasks[0]->progressLock);
        return b->result.entryStatus[37].code == StatusCode::OK;
    });
    REQUIRE(f.scheduler.notifications == 0);
    Reply(x);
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
    Reply(f.a.Sent(0));
    Reply(f.a.Sent(1));
    REQUIRE(f.a.owner != f.b.owner);
    Reply(f.b.Sent(0));
    Await([&] { return f.scheduler.notifications == 3; });
    REQUIRE(a->subTasks[1]->retryTime == 0);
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
        f.a.revert = true;
        auto a = MakeTask(1, 3);
        f.Queue(a);
        f.scheduler.gate = true;
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(f.a.submitted == 1 && !f.a.Sent(0));
        REQUIRE(a->result.entryStatus[2].code == StatusCode::IO_ERROR);
        f.Stop();
    }
    {
        Fixture f;
        f.a.available = Availability::NoPath;
        auto a = MakeTask(1, 1);
        f.Queue(a);
        f.scheduler.gate = true;
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(f.a.lookups == 3 && a->subTasks[0]->retryTime == 2);
        REQUIRE(a->result.entryStatus[0].code == StatusCode::CONNECTION_ERROR);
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
    Reply(f.a.Sent(0));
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

void DeleteAndExpire()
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
        Reply(f.a.Sent(0));
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(f.a.submitted == 1 && a->result.entryStatus[0].ok());
        REQUIRE(a->result.entryStatus[1].code == StatusCode::CONNECTION_ERROR);
        f.Stop();
    }
    {
        Fixture f;
        auto a = MakeTask(8, 1);
        f.Queue(a);
        AdvanceDeadline(*a->subTasks[0]);  // Before the scheduler exposes its head.
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(a->result.entryStatus[0].code == StatusCode::TIMEOUT);
        REQUIRE(!f.scheduler.disconnects && !f.a.submitted);
        f.Stop();
    }
    {
        Fixture f;
        f.a.limit = 1;
        auto a = MakeTask(7, 2);
        f.Queue(a);
        f.scheduler.gate = true;
        Await([&] { return f.a.Sent(1) != nullptr; });
        Reply(f.a.Sent(0), false);
        AdvanceDeadline(*a->subTasks[0]);
        Await([&] { return f.scheduler.disconnects == 1; });
        REQUIRE(!f.scheduler.notifications);
        Reply(f.a.Sent(1));
        f.a.Sent(0)->writersStopped = true;
        Await([&] { return f.scheduler.notifications == 1; });
        REQUIRE(a->result.entryStatus[0].ok());
        REQUIRE(a->result.entryStatus[1].code == StatusCode::TIMEOUT);
        f.Stop();
    }
    {
        Fixture f;
        auto a = MakeTask(8, 2);
        auto b = MakeTask(9, 4);
        f.Queue(a);
        f.Queue(b);
        f.scheduler.gate = true;
        Await([&] { return f.a.Sent(0) != nullptr; });
        auto batch = f.a.Sent(0);
        REQUIRE(batch->results.size() == 6);
        AdvanceDeadline(*a->subTasks[0]);
        Await([&] { return f.scheduler.disconnects == 1; });
        Reply(batch, false);  // Late success, DMA not yet confirmed stopped.
        REQUIRE(f.worker.Stop().code == StatusCode::RESOURCE_BUSY);
        REQUIRE(f.destroyed == 0);
        REQUIRE(!f.scheduler.notifications);
        batch->writersStopped = true;
        Await([&] { return f.scheduler.notifications == 2; });
        REQUIRE(f.scheduler.disconnects == 1);
        REQUIRE(a->subTasks[0]->timedOut && !b->subTasks[0]->timedOut);
        REQUIRE(a->result.entryStatus[0].code == StatusCode::TIMEOUT && b->result.entryStatus[0].ok());
        f.Stop();
    }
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
    DeleteAndExpire();
    std::puts("W01-W09 PASS");
}
