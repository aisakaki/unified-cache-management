// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "kv21/completion.h"
#include "kv21/codec.h"
#include <cstdlib>
#include <cstdio>
#include <new>
#include <thread>
#include <type_traits>

namespace {
using namespace kv;
using namespace kv::v21;

#define CHECK(expr) do { if (!(expr)) { \
    std::fprintf(stderr, "check failed at %s:%d: %s\n", __FILE__, __LINE__, #expr); \
    std::abort(); \
} } while (false)

// Keep the opaque CM pin alive without linking the real connection implementation.
auto Pin()
{
    static const auto owner = std::make_shared<int>(42);
    return std::shared_ptr<const PathLifetime>(owner, reinterpret_cast<const PathLifetime*>(owner.get()));
}

struct ErrorPort final : Provider {
    unsigned requests{}, attempts{};
    Status RequestQPError(PathId path) override
    {
        CHECK(path.connId == 41 && path.qpId == 2);
        ++attempts;
        if (!requests) { ++requests; }  // Provider coalesces requests for the same path.
        return Status::OK();
    }
    Status ResolveMemory(const SelectedPath&, Range<const Buffer>, Range<MrUse>) const override
    { std::abort(); }
    Status AsyncSend(const SealedGroup&, const MemAddr&, const MemAddr&) noexcept override
    { std::abort(); }
    Status CheckWritersStopped(WRGroupId) const override { std::abort(); }
    Status Malloc(std::size_t, MemType, MemAddr&) override { std::abort(); }
    Status Free(MemType, MemAddr&) override { std::abort(); }
    Status Init(const IoLimits&, const ConnectionOptions&) override { std::abort(); }
    Status Start(const BufferLayout&) override { std::abort(); }
    Status Quiesce() override { std::abort(); }
    Status Shutdown() override { std::abort(); }
    Status CreateConnection(const ConnectionSpec&, NegotiatedPath&) override { std::abort(); }
    Status DeleteConnection(ConnectionId) override { std::abort(); }
    Status PollQPEvent(QpEvent&) override { std::abort(); }
    Status RegisterRegions(Range<const MemoryRegion>, std::vector<RegisteredMemory>&,
                           std::vector<RegistrationOutcome>&) override { std::abort(); }
    Status UnregisterRegions(Range<const RegisteredMemory>,
                             std::vector<RegistrationOutcome>&) override { std::abort(); }
};

struct Paths final : PathControl, NodeCredits {
    ChannelState state{ChannelState::Active};
    unsigned reduced{};
    Status GetNodeId(ConnectionId id, NodeId& node) const override
    {
        CHECK(id == 41);
        node = 7;
        return Status::OK();
    }
    Status AddNodeWQE(NodeId, std::size_t) noexcept override { std::abort(); }
    Status ReduceNodeWQE(NodeId node, std::size_t n) noexcept override
    {
        CHECK(node == 7 && n == 1);
        ++reduced;
        return Status::OK();
    }
    Availability HasAvailableConnection(const PathRequest&) const override { std::abort(); }
    Status GetQPState(PathId, QpState& out) const override
    {
        out.channel = state;
        return Status::OK();
    }
    Status UpdateQPState(PathId, ChannelState next) override
    {
        CHECK(next == ChannelState::Draining && state == ChannelState::Active);
        state = next;
        return Status::OK();
    }
    void RecordSend(PathId, TimePoint) noexcept override { std::abort(); }
    std::size_t returned{};
    std::size_t calls{};
    void ReleaseQPInflight(QpDebit debit) noexcept override
    {
        CHECK(debit.pin && debit.path.connId == 41 && debit.path.qpId == 2);
        returned += debit.ioNum;
        ++calls;
    }
    Availability SelectConnection(const PathRequest&, ConnectionChoice&) override { std::abort(); }
    Availability SelectQP(const ConnectionChoice&, std::size_t, SelectedPath&) override
    {
        std::abort();
    }
    Availability SelectAdminQP(const ConnectionChoice&, SelectedPath&) override { std::abort(); }
    Availability CheckProbe(const Probe&, TimePoint, SelectedPath&) override { std::abort(); }
    Availability ConsumeQPInflight(const PathRequest&, const SelectedPath&, std::size_t,
                                   TimePoint, QpDebit&) override { std::abort(); }
};

static_assert(std::is_base_of_v<ResponseSlots, WriteRspLooper>);

// The fake exposes only physical response state. Completion must own every debit.
struct Slots final : Buffers {
    explicit Slots(bool manual = true) : manualScan(manual) { layout.wrGroupCount = 1; }
    BufferLayout layout{};
    WRGroup wr{};
    const bool manualScan;
    const std::thread::id caller{std::this_thread::get_id()};
    std::atomic<bool> published{false};
    std::size_t settled{};
    std::size_t wqe{};
    std::size_t released{};
    std::byte flags[128]{};
    bool stopped{};
    TimePoint sent{std::chrono::steady_clock::now()};
    bool IsReserved(SlotKey key) const override
    {
        return key.wrGroupId == 0 && key.slotId < 2 && !published.load();
    }
    bool NextPublished(std::size_t scanner, std::size_t count, std::int64_t& cursor,
                       ResponseView& out) override
    {
        CHECK(scanner == 0 && count == 1);
        if (manualScan && caller != std::this_thread::get_id()) { return false; }
        if (!published.load() || released) { return false; }
        cursor = 0;
        out = {0, 2, settled, &wr, sent, flags};
        return true;
    }
    void MarkProcessed(SlotKey key) override
    {
        auto bit = std::byte(1U << key.slotId);
        CHECK((flags[0] & bit) == std::byte{});
        flags[0] |= bit;
        ++settled;
    }
    void ReleaseInflightWQE() noexcept override { ++wqe; }
    Status CheckWritersStopped(WRGroupId group) const override
    {
        CHECK(!group && settled == 2);
        return {stopped ? StatusCode::OK : StatusCode::IN_PROGRESS, {}};
    }
    Status ReleaseWRGroup(WRGroupId group) override
    {
        CHECK(!group && stopped && !released && settled == 2);
        ++released;
        std::memset(&wr, 0xff, sizeof(wr));  // Results must already outlive the slots.
        return Status::OK();
    }

    const BufferLayout& Layout() const override { return layout; }
    Status AllocateSGEGroup(WorkerId, OpenGroup&) override { std::abort(); }
    Allocation AllocateSGEBuffer(OpenGroup&, Range<Reservation>) override { std::abort(); }
    Status PayloadLimit(Command, std::size_t, std::size_t&) const override { std::abort(); }
    Status Encode(const SubBatch&, const CommandMeta&, Range<const MrUse>,
                  const Reservation&) override { std::abort(); }
    void Rollback(OpenGroup&, Range<const Reservation>) noexcept override { std::abort(); }
    Status SealSGEGroup(OpenGroup&, SealedGroup&) override { std::abort(); }

    static CommandRecord Record(std::uint8_t n)
    {
        auto batch = std::make_shared<SubBatchContext>();
        batch->results.resize(n);
        return {{}, Command::Exist, std::move(batch), {}};
    }

    BatchRef Register(ResponseSlots& bindings, SlotId slot, std::uint8_t n)
    {
        auto* m = wr.slots[slot].meta;
        codec::Put(m, slot);
        codec::Put(m + 3, ConnectionId{41});
        codec::Put(m + 5, QpId{2});
        codec::Put(m + 6, n);
        auto record = Record(n);
        auto batch = record.batch;
        QpDebit* draft{};
        CHECK(bindings.Associate({0, slot}, std::move(record), draft).ok());
        CHECK(draft && !draft->pin);
        draft->pin = Pin();
        draft->path = {41, 2};
        draft->ioNum = n;
        CHECK(!bindings.WithdrawDraft({0, slot}).batch);
        CHECK(!record.debit.pin && !record.batch);
        CHECK(batch->response && batch->response->slotId == slot && batch->response->wrGroupId == 0);
        return batch;
    }
};

void AssociationOwnership()
{
    Slots bm;
    Paths cm;
    ErrorPort device;
    WriteRspLooper loop(cm, bm, cm, device);
    auto record = Slots::Record(2);
    QpDebit* draft{};
    const SlotKey key{0, 0};
    CHECK(!loop.Associate(key, std::move(record), draft).ok());
    bm.layout.wrGroupCount = 0;
    CHECK(!loop.Start(1).ok());
    bm.layout.wrGroupCount = 1;
    CHECK(loop.Start(1).ok());
    CHECK(!loop.Associate({1, 0}, std::move(record), draft).ok());
    CHECK(!loop.Associate({0, 2}, std::move(record), draft).ok());
    CHECK(!loop.Associate({0, 1024}, std::move(record), draft).ok());
    CHECK(!record.debit.pin && record.batch && !record.batch->response);
    auto initial = Slots::Record(2);
    auto first = initial.batch;
    CHECK(loop.Associate(key, std::move(initial), draft).ok());
    CHECK(!loop.Associate(key, std::move(record), draft).ok());
    CHECK(!record.debit.pin && record.batch && !record.batch->response);
    CHECK(loop.Stop().code == StatusCode::RESOURCE_BUSY);
    std::weak_ptr<SubBatchContext> retained = first;
    first.reset();
    CHECK(!retained.expired());
    {
        auto withdrawn = loop.WithdrawDraft(key);
        CHECK(withdrawn.batch == retained.lock() && !withdrawn.batch->response);
        CHECK(!withdrawn.debit.pin && !withdrawn.debit.ioNum);
        CHECK(!loop.WithdrawDraft(key).batch);
    }
    CHECK(retained.expired());
    CHECK(loop.Associate(key, std::move(record), draft).ok());
    CHECK(loop.WithdrawDraft(key).batch);
    CHECK(!bm.wqe && !cm.calls && !bm.settled && !bm.released);
    CHECK(loop.Stop().ok());
    CHECK(loop.Start(1).ok() && loop.Stop().ok());
}

void Exercise()
{
    Slots bm;
    Paths cm;
    ErrorPort device;
    WriteRspLooper loop(cm, bm, cm, device);
    CHECK(!loop.Start(0).ok());
    CHECK(loop.Start(1).ok() && !loop.Start(1).ok());
    auto first = bm.Register(loop, 0, 2);
    auto second = bm.Register(loop, 1, 3);
    bm.published.store(true);
    CHECK(!loop.WithdrawDraft({0, 1}).debit.pin);  // No withdrawal after publication.
    QpDebit* draft{};
    auto late = Slots::Record(3);
    CHECK(!loop.Associate({0, 1}, std::move(late), draft).ok() && !late.debit.pin && late.batch);
    CHECK(!loop.ScanOnce(1).ok() && loop.ScanOnce(0).ok());
    CHECK(!first->completed && !second->completed && !cm.calls);
    CHECK(!device.requests);
    bm.sent -= std::chrono::seconds(2);
    CHECK(loop.ScanOnce(0).ok() && loop.ScanOnce(0).ok());
    CHECK(device.attempts == 2 && device.requests == 1 && cm.state == ChannelState::Draining);
    CHECK(!cm.calls && !cm.reduced && !bm.wqe && !first->completed && !second->completed);
    IoResult results[] = {{StatusCode::OK, true, {}}, {StatusCode::OK, false, {}},
                          {StatusCode::NOT_FOUND, {}, {}}};
    auto& response = bm.wr.slots[1];
    CHECK(codec::Publish(response, StatusCode::PARTIAL_FAILED, {results, 3}));
    CHECK(!codec::Publish(response, StatusCode::IO_ERROR));
    CHECK(loop.ScanOnce(0).ok() && loop.ScanOnce(0).ok());
    CHECK(second->completed && !first->completed && !second->writersStopped);
    CHECK(!second->response && first->response);
    CHECK(second->commandStatus == StatusCode::PARTIAL_FAILED);
    CHECK(second->results[0].exists == true && second->results[1].exists == false);
    CHECK(second->results[2].code == StatusCode::NOT_FOUND);
    CHECK(bm.wqe == 1 && cm.calls == 1 && cm.returned == 3 && !bm.released);
    auto& error = bm.wr.slots[0];
    CHECK(codec::Publish(error, StatusCode::CONNECTION_ERROR));
    codec::Put(error.meta + 5, QpId{5});  // Stale path must not settle this slot.
    CHECK(!loop.ScanOnce(0).ok() && cm.calls == 1 && bm.wqe == 1);
    codec::Put(error.meta + 5, QpId{2});
    CHECK(loop.ScanOnce(0).code == StatusCode::IN_PROGRESS);
    CHECK(first->completed && !first->response && !first->writersStopped);
    CHECK(loop.Stop().code == StatusCode::RESOURCE_BUSY);
    CHECK(first->results[0].code == StatusCode::CONNECTION_ERROR);
    CHECK(first->results[1].code == StatusCode::CONNECTION_ERROR);
    CHECK(cm.calls == 2 && cm.returned == 5 && bm.wqe == 2 && !bm.released);
    bm.stopped = true;
    CHECK(loop.ScanOnce(0).ok() && loop.ScanOnce(0).ok());
    CHECK(first->writersStopped && second->writersStopped);
    CHECK(first->results[1].code == StatusCode::CONNECTION_ERROR);
    CHECK(second->results[0].exists == true && second->results[2].code == StatusCode::NOT_FOUND);
    CHECK(bm.released == 1 && bm.wqe == 2 && cm.reduced == 2 && cm.calls == 2 && cm.returned == 5);
    CHECK(loop.Stop().ok());
}
}  // namespace

// The fake latch arbitrates simultaneous CPU writers only. This test does not
// assert that a disk DMA and a host writer can use the same mechanism.
static void ConcurrentPublication()
{
    Slots bm(false);
    Paths cm;
    ErrorPort device;
    WriteRspLooper loop(cm, bm, cm, device);
    CHECK(loop.Start(1).ok());
    auto a = bm.Register(loop, 0, 1);
    auto b = bm.Register(loop, 1, 1);
    bm.stopped = true;
    // Finish both writers before enabling reclamation. The observer never
    // publishes the second response until the first slot's writers have joined.
    std::atomic<unsigned> wins{0};
    auto writer = [&](StatusCode code) {
        if (codec::Publish(bm.wr.slots[0], code)) { ++wins; }
    };
    bm.published.store(true);
    std::thread t1(writer, StatusCode::IO_ERROR);
    std::thread t2(writer, StatusCode::CONNECTION_ERROR);
    t1.join();
    t2.join();
    CHECK(wins.load() == 1);
    CHECK(codec::Publish(bm.wr.slots[1], StatusCode::TIMEOUT));
    auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!b->writersStopped.load() && std::chrono::steady_clock::now() < until) {
        std::this_thread::yield();
    }
    CHECK(loop.Stop().ok());
    CHECK(a->writersStopped && b->writersStopped && bm.released == 1);
    CHECK(cm.calls == 2 && cm.returned == 2 && bm.wqe == 2);
    CHECK(a->results[0].code == StatusCode::IO_ERROR ||
          a->results[0].code == StatusCode::CONNECTION_ERROR);
    CHECK(b->results[0].code == StatusCode::TIMEOUT);
}

int main()
{
    AssociationOwnership();
    Exercise();
    ConcurrentPublication();
}
