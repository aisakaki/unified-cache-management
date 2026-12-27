// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "kv21/buffer.h"
#include "kv21/codec.h"
#include <cstdlib>
#include <cstdio>
#include <new>
#include <type_traits>
#include <thread>
#include <atomic>

namespace {
using namespace kv;
using namespace kv::v21;

#define CHECK(expr) do { if (!(expr)) { \
    std::fprintf(stderr, "check failed at %s:%d: %s\n", __FILE__, __LINE__, #expr); \
    std::abort(); \
} } while (false)

static_assert(!std::is_base_of_v<ResponseSlots, BufferManager>);

struct Memory final : Provider {
    int held = 0;
    bool failSecond = false;
    bool stopped = false;
    Status Malloc(std::size_t bytes, MemType type, MemAddr& out) override
    {
        if (type == MemType::Share && failSecond) { return {StatusCode::RESOURCE_BUSY, {}}; }
        auto* block = ::operator new(bytes, std::align_val_t{64});
        out = {block, block};
        ++held;
        return Status::OK();
    }
    Status Free(MemType, MemAddr& block) override
    {
        CHECK(block.hostAddr && held > 0);
        ::operator delete(block.hostAddr, std::align_val_t{64});
        --held;
        block = {};
        return Status::OK();
    }
    Status CheckWritersStopped(WRGroupId) const override
    {
        return {stopped ? StatusCode::OK : StatusCode::IN_PROGRESS, {}};
    }
    Status ResolveMemory(const SelectedPath&, Range<const Buffer>, Range<MrUse>) const override
    {
        std::abort();
    }
    Status AsyncSend(const SealedGroup&, const MemAddr&, const MemAddr&) noexcept override
    {
        std::abort();
    }
    Status Init(const IoLimits&, const ConnectionOptions&) override { std::abort(); }
    Status Start(const BufferLayout&) override { std::abort(); }
    Status Quiesce() override { std::abort(); }
    Status Shutdown() override { std::abort(); }
    Status CreateConnection(const ConnectionSpec&, NegotiatedPath&) override { std::abort(); }
    Status RequestQPError(PathId) override { std::abort(); }
    Status DeleteConnection(ConnectionId) override { std::abort(); }
    Status PollQPEvent(QpEvent&) override { std::abort(); }
    Status RegisterRegions(Range<const MemoryRegion>, std::vector<RegisteredMemory>&,
                           std::vector<RegistrationOutcome>&) override { std::abort(); }
    Status UnregisterRegions(Range<const RegisteredMemory>,
                             std::vector<RegistrationOutcome>&) override { std::abort(); }
};

void Exercise()
{
    Memory memory;
    BufferManager bm(memory);
    IoLimits cfg{};
    cfg.sendCores = cfg.workersPerCore = 1;
    cfg.maxInflightWqe = 0;
    CHECK(!bm.Init(cfg).ok());
    cfg.maxInflightWqe = 1024;
    memory.failSecond = true;
    CHECK(!bm.Init(cfg).ok() && memory.held == 0);
    memory.failSecond = false;
    CHECK(bm.Init(cfg).ok());
    const auto& l = bm.Layout();
    CHECK(l.groupCount == 2 && l.wrGroupCount == 8 && l.responseOffset == 4096);
    CHECK(memory.held == 2 && !bm.Init(cfg).ok());
    auto* ring = l.rings.at(0).host;
    CHECK(codec::LoadPosition(ring->head) == 1 && codec::LoadPosition(ring->tail) == 1);

    OpenGroup g{};
    CHECK(bm.AllocateSGEGroup(0, g).ok());
    CHECK(g.id == 0 && g.curAllocSlot == -1);
    CHECK(!bm.IsReserved({g.wrGroupId, 0}));
    std::int64_t cursor = -1;
    ResponseView view{};
    CHECK(!bm.NextPublished(0, 1, cursor, view));
    std::vector<Reservation> many(1025);
    auto a = bm.AllocateSGEBuffer(g, {many.data(), 1023});
    CHECK(a.status.ok() && a.allocated == 1023);
    CHECK(bm.IsReserved(many[1022].response) && !bm.IsReserved({g.wrGroupId, 1023}));
    auto b = bm.AllocateSGEBuffer(g, {many.data() + 1023, 2});
    CHECK(b.status.ok() && b.allocated == 1 && many[1023].response.slotId == 1023);
    CHECK(!bm.AllocateSGEBuffer(g, {many.data(), 1}).status.ok());
    bm.Rollback(g, {many.data(), 1});  // Non-tail withdrawal must have no effect.
    CHECK(g.curAllocSlot == 1023 && bm.IsReserved(many[1023].response));
    bm.Rollback(g, {many.data(), 1024});
    CHECK(!bm.IsReserved(many[0].response) && !bm.IsReserved(many[1023].response));
    CHECK(g.curAllocSlot == -1 && bm.AllocateSGEGroup(0, g).ok());

    Reservation slot{};
    CHECK(bm.AllocateSGEBuffer(g, {&slot, 1}).allocated == 1);
    std::size_t limit{};
    CHECK(bm.PayloadLimit(Command::Load, 64 + 36 * 3, limit).ok() && limit == 3);
    CHECK(!bm.PayloadLimit(Command::Load, 99, limit).ok());
    CHECK(!bm.PayloadLimit(Command::GetCustomInfo, 4096, limit).ok());
    ResolvedIo io[2]{};
    MrUse uses[2]{};
    for (std::size_t i = 0; i < 2; ++i) {
        io[i].kvns = 7;
        io[i].offset = static_cast<std::uint32_t>(i * 4096);
        io[i].key[0] = std::byte{0x22};
        io[i].key[15] = std::byte(0xa1 + i);
        io[i].buffer.region.addr = 0x100008000ULL + i * 8192;
        io[i].buffer.region.size = 4096;
        uses[i] = {io[i].buffer, static_cast<std::uint32_t>(0xfedcba98U + i)};
    }
    const SubBatch batch{{10, Command::Load, {}}, 7, {}, {io, 2}, 2};
    const CommandMeta meta{0, {41, 2}, 2, true};
    CHECK(!bm.Encode(batch, meta, {uses, 1}, slot).ok());
    CHECK(bm.Encode(batch, meta, {uses, 2}, slot).ok());
    codec::Request req;
    CHECK(codec::DecodeRequest(*slot.send, req).ok());
    CHECK(req.io.size() == 2 && req.command == Command::Load && req.kvns == 7 && req.signaled);
    CHECK(req.path.connId == 41 && req.path.qpId == 2 && req.ioNum == 2);
    CHECK(req.responseAddress == reinterpret_cast<std::uintptr_t>(slot.writeRsp->payload));
    for (std::size_t i = 0; i < 2; ++i) {
        CHECK(req.io[i].key == io[i].key && req.io[i].offset == io[i].offset);
        CHECK(req.io[i].buffer.region.addr == io[i].buffer.region.addr);
        CHECK(req.io[i].buffer.region.size == 4096 && req.mrKeys[i] == uses[i].mrKey);
    }
    CHECK(slot.send->payload[0] == std::byte{0x46});
    CHECK(slot.send->payload[64 + 4 + 15] == std::byte{0xa1});
    CHECK(slot.send->payload[64 + 36 + 4 + 15] == std::byte{0xa2});
    SealedGroup sealed{};
    // Completion owns the separate binding table. This test only drives physical slots.
    CHECK(bm.IsReserved(slot.response) && !bm.IsReserved({g.wrGroupId, 1}));
    CHECK(!bm.IsReserved({8, 0}) && !bm.IsReserved({g.wrGroupId, 1024}));
    CHECK(!bm.NextPublished(0, 1, cursor, view));
    CHECK(bm.SealSGEGroup(g, sealed).ok() && !bm.IsReserved(slot.response));
    CHECK(!bm.SealSGEGroup(g, sealed).ok());
    CHECK(!bm.NextPublished(1, 2, cursor, view));
    CHECK(bm.NextPublished(0, 2, cursor, view) && view.id == 0 && view.slotNum == 1);
    CHECK(codec::LoadPosition(ring->tail) == 0);
    CHECK(view.sendTime != TimePoint{});
    const auto stamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        view.sendTime.time_since_epoch()).count();
    CHECK(codec::Get<std::uint16_t>(view.image->meta + 8) == static_cast<std::uint16_t>(stamp));
    CHECK(!bm.Shutdown().ok());
    // Pre-fill head without publishing an ambiguous head == tail.
    CHECK(bm.AllocateSGEGroup(0, g).ok() && g.id == 1 && g.wrGroupId != view.id);
    Reservation next{};
    CHECK(bm.AllocateSGEBuffer(g, {&next, 1}).allocated == 1);
    std::atomic<bool> entered{false}, finished{false};
    std::thread sealer([&] {
        entered = true;
        CHECK(bm.SealSGEGroup(g, sealed).ok());
        finished = true;
    });
    while (!entered) { std::this_thread::yield(); }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    CHECK(!finished && codec::LoadPosition(ring->tail) == 0);
    codec::StorePosition(ring->head, 0);
    sealer.join();
    CHECK(finished && codec::LoadPosition(ring->tail) == 1);
    codec::StorePosition(ring->head, 1);
    bm.MarkProcessed(next.response);
    bm.ReleaseInflightWQE();
    bm.ReleaseInflightWQE();
    bm.MarkProcessed(slot.response);
    bm.MarkProcessed(slot.response);
    CHECK(!bm.ReleaseWRGroup(view.id).ok());
    memory.stopped = true;
    CHECK(bm.ReleaseWRGroup(next.response.wrGroupId).ok());
    CHECK(bm.ReleaseWRGroup(view.id).ok() && !bm.IsReserved(slot.response));
    CHECK(!bm.ReleaseWRGroup(view.id).ok());
    CHECK(bm.Shutdown().ok() && memory.held == 0);
    CHECK(bm.Shutdown().ok());
}

void CreditBounds()
{
    Memory memory;
    BufferManager bm(memory);
    IoLimits cfg{};
    cfg.sendCores = cfg.workersPerCore = 1;
    cfg.maxInflightWqe = 2;
    CHECK(bm.Init(cfg).ok());
    OpenGroup g{};
    CHECK(bm.AllocateSGEGroup(0, g).ok());
    Reservation slots[3]{};
    CHECK(bm.AllocateSGEBuffer(g, {slots, 3}).status.code == StatusCode::INVALID_ARGUMENT);
    CHECK(bm.AllocateSGEBuffer(g, {slots, 1}).allocated == 1);
    CHECK(bm.AllocateSGEBuffer(g, {slots + 1, 2}).status.code == StatusCode::INVALID_ARGUMENT);
    CHECK(g.curAllocSlot == 0);
    CHECK(bm.AllocateSGEBuffer(g, {slots + 1, 1}).exhaustedWqe);
    bm.Rollback(g, {slots, 2});
    CHECK(bm.Shutdown().ok());
    cfg.workersPerCore = 3;
    cfg.maxInflightWqe = 3073;
    CHECK(bm.Init(cfg).ok());
    const auto& layout = bm.Layout();
    CHECK(layout.groupCount == 7 && layout.wrGroupCount == 28 && layout.rings.size() == 3);
    CHECK(layout.rings[0].lastSGEGroupId == 6 && layout.rings[1].lastSGEGroupId == 4 &&
          layout.rings[2].lastSGEGroupId == 5);
    CHECK(bm.Shutdown().ok() && !memory.held);
}

void WaitForFullCredit()
{
    Memory memory;
    BufferManager bm(memory);
    IoLimits cfg{};
    cfg.sendCores = cfg.workersPerCore = 1;
    cfg.maxInflightWqe = 2 * kSlotsPerGroup;
    CHECK(bm.Init(cfg).ok());
    auto* ring = bm.Layout().rings.at(0).host;
    std::vector<Reservation> slots(kSlotsPerGroup);
    OpenGroup g{};
    WRGroupId groups[2]{};
    for (auto& id : groups) {
        CHECK(bm.AllocateSGEGroup(0, g).ok());
        id = g.wrGroupId;
        auto a = bm.AllocateSGEBuffer(g, {slots.data(), slots.size()});
        CHECK(a.status.ok() && a.allocated == slots.size());
        SealedGroup sealed{};
        CHECK(bm.SealSGEGroup(g, sealed).ok());
        codec::StorePosition(ring->head, sealed.id);
    }
    CHECK(bm.AllocateSGEGroup(0, g).ok());
    std::atomic<bool> entered{false}, done{false};
    std::thread waiter([&] {
        entered = true;
        auto a = bm.AllocateSGEBuffer(g, {slots.data(), 2});
        CHECK(a.status.ok() && a.allocated == 2 && a.exhaustedWqe);
        done = true;
    });
    while (!entered) { std::this_thread::yield(); }
    bm.ReleaseInflightWQE();
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    CHECK(!done);
    bm.ReleaseInflightWQE();
    waiter.join();
    CHECK(done);
    bm.Rollback(g, {slots.data(), 2});
    memory.stopped = true;
    std::size_t settled = 0;
    for (auto id : groups) {
        for (SlotId i = 0; i < kSlotsPerGroup; ++i) {
            bm.MarkProcessed({id, i});
            if (settled++ >= 2) { bm.ReleaseInflightWQE(); }
        }
        CHECK(bm.ReleaseWRGroup(id).ok());
    }
    CHECK(bm.Shutdown().ok() && memory.held == 0);
}
}  // namespace

int main() { Exercise(); CreditBounds(); WaitForFullCredit(); }
