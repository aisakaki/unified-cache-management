// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "kv21/completion.h"
#include "kv21/codec.h"
#include <cstdlib>
#include <cstdio>
#include <new>
#include <thread>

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

struct Paths final : PathControl {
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

struct Slots final : ResponseSlots, Buffers {
    WRGroup wr{};
    std::array<std::optional<CommandRecord>, 2> commands;
    std::size_t settled{};
    std::size_t wqe{};
    std::size_t released{};
    std::byte flags[128]{};
    bool stopped{};
    Status Associate(SlotKey, CommandRecord&&) override { std::abort(); }
    CommandRecord Withdraw(SlotKey) override { std::abort(); }
    bool NextPublished(std::size_t scanner, std::size_t count, std::int64_t& cursor,
                       ResponseView& out) override
    {
        CHECK(scanner == 0 && count == 1);
        if (released) { return false; }
        cursor = 0;
        out = {0, 2, settled, &wr, flags};
        return true;
    }
    const CommandRecord& Lookup(SlotKey key) const override
    {
        CHECK(!released && key.wrGroupId == 0 && key.slotId < 2);
        return commands[key.slotId].value();
    }
    CommandRecord Detach(SlotKey key) override
    {
        auto& old = commands[key.slotId];
        auto r = std::move(old.value());
        old.reset();
        return r;
    }
    void MarkProcessed(SlotKey key) override
    {
        auto bit = std::byte(1U << key.slotId);
        CHECK((flags[0] & bit) == std::byte{} && !commands[key.slotId]);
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

    const BufferLayout& Layout() const override { std::abort(); }
    Status AllocateSGEGroup(WorkerId, OpenGroup&) override { std::abort(); }
    Allocation AllocateSGEBuffer(OpenGroup&, Range<Reservation>) override { std::abort(); }
    Status PayloadLimit(Command, std::size_t, std::size_t&) const override { std::abort(); }
    Status Encode(const SubBatch&, const CommandMeta&, Range<const MrUse>,
                  const Reservation&) override { std::abort(); }
    void Rollback(OpenGroup&, Range<const Reservation>) noexcept override { std::abort(); }
    Status SealSGEGroup(OpenGroup&, SealedGroup&) override { std::abort(); }

    BatchRef Register(SlotId slot, std::uint8_t n)
    {
        auto batch = std::make_shared<SubBatchContext>();
        batch->results.resize(n);
        batch->response = SlotKey{0, slot};
        auto* m = wr.slots[slot].meta;
        codec::Put(m, slot);
        codec::Put(m + 3, ConnectionId{41});
        codec::Put(m + 5, QpId{2});
        codec::Put(m + 6, n);
        QpDebit token;
        token.pin = Pin();
        token.path = {41, 2};
        token.ioNum = n;
        commands[slot].emplace(CommandRecord{std::move(token), Command::Exist, batch, {}});
        return batch;
    }
};

void Exercise()
{
    Slots bm;
    Paths cm;
    WriteRspLooper loop(bm, cm, bm);
    CHECK(!loop.Start(0).ok());
    auto first = bm.Register(0, 2);
    auto second = bm.Register(1, 3);
    CHECK(!loop.ScanOnce(1).ok() && loop.ScanOnce(0).ok());
    CHECK(!first->completed && !second->completed && !cm.calls);
    IoResult results[] = {{StatusCode::OK, true, {}}, {StatusCode::OK, false, {}},
                          {StatusCode::NOT_FOUND, {}, {}}};
    auto& response = bm.wr.slots[1];
    CHECK(codec::Publish(response, StatusCode::PARTIAL_FAILED, {results, 3}));
    CHECK(!codec::Publish(response, StatusCode::IO_ERROR));
    CHECK(loop.ScanOnce(0).ok() && loop.ScanOnce(0).ok());
    CHECK(second->completed && !first->completed && !second->writersStopped);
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
    CHECK(first->completed && !first->writersStopped);
    CHECK(first->results[0].code == StatusCode::CONNECTION_ERROR);
    CHECK(first->results[1].code == StatusCode::CONNECTION_ERROR);
    CHECK(cm.calls == 2 && cm.returned == 5 && bm.wqe == 2 && !bm.released);
    bm.stopped = true;
    CHECK(loop.ScanOnce(0).ok() && loop.ScanOnce(0).ok());
    CHECK(first->writersStopped && second->writersStopped);
    CHECK(first->results[1].code == StatusCode::CONNECTION_ERROR);
    CHECK(second->results[0].exists == true && second->results[2].code == StatusCode::NOT_FOUND);
    CHECK(bm.released == 1 && bm.wqe == 2 && cm.calls == 2 && cm.returned == 5);
    CHECK(loop.Stop().ok());
}
}  // namespace

// The fake latch arbitrates simultaneous CPU writers only. This test does not
// assert that a disk DMA and a host writer can use the same mechanism.
static void ConcurrentPublication()
{
    Slots bm;
    Paths cm;
    WriteRspLooper loop(bm, cm, bm);
    auto a = bm.Register(0, 1);
    auto b = bm.Register(1, 1);
    bm.stopped = true;
    // Finish both writers before enabling reclamation. The observer never
    // publishes the second response until the first slot's writers have joined.
    std::atomic<unsigned> wins{0};
    auto writer = [&](StatusCode code) {
        if (codec::Publish(bm.wr.slots[0], code)) { ++wins; }
    };
    CHECK(loop.Start(1).ok());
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
    Exercise();
    ConcurrentPublication();
}
