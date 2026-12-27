// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "kv21/pipeline.h"
#include "kv21/codec.h"
#include <cstdlib>
#include <cstdio>
#include <new>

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

struct Paths final : PathControl, NodeCredits {
    int commands{};
    int sends{};
    Status GetNodeId(ConnectionId, NodeId&) const override { std::abort(); }
    Availability HasAvailableConnection(const PathRequest&) const override { return selection; }
    Status GetQPState(PathId, QpState&) const override { std::abort(); }
    Status UpdateQPState(PathId, ChannelState) override { std::abort(); }
    void RecordSend(PathId path, TimePoint) noexcept override { CHECK(path.connId == 41); ++sends; }
    Status AddNodeWQE(NodeId node, std::size_t n) noexcept override
    {
        CHECK(node == 10 && n == 1);
        ++commands;
        return Status::OK();
    }
    Status ReduceNodeWQE(NodeId node, std::size_t n) noexcept override
    {
        CHECK(node == 10 && n == 1 && commands > 0);
        --commands;
        return Status::OK();
    }
    int inflight = 0;
    unsigned selections{};
    unsigned consumes{};
    QpId nextQp{3};
    QpId consumed{};
    int admin = 0;
    int probes = 0;
    Availability selection = Availability::Ready;
    Availability debit = Availability::Ready;
    Availability SelectConnection(const PathRequest& r, ConnectionChoice& choice) override
    {
        CHECK(!r.probe);
        ++selections;
        choice = {Pin(), 41, r.command, r.command == Command::Exist};
        return selection;
    }
    Availability SelectQP(const ConnectionChoice& c, std::size_t limit, SelectedPath& path) override
    {
        CHECK(!c.useAdmin && limit == 16);
        path = {c, {41, nextQp}, 12, 4096, 8, 4, 2};
        return selection;
    }
    Availability SelectAdminQP(const ConnectionChoice& c, SelectedPath& path) override
    {
        CHECK(c.useAdmin);
        ++admin;
        path = {c, {41, 0}, 4, 4096, 8, 4, 2};
        return selection;
    }
    Availability CheckProbe(const Probe& p, TimePoint, SelectedPath& path) override
    {
        ++probes;
        path = {{Pin(), p.target.connId, Command::KeepAlive, false}, p.target, 1, 4096, 1, 4, 2};
        return selection;
    }
    Availability ConsumeQPInflight(const PathRequest&, const SelectedPath& path, std::size_t n,
                                    TimePoint, QpDebit& out) override
    {
        ++consumes;
        consumed = path.id.qpId;
        if (debit == Availability::Ready) {
            inflight += static_cast<int>(n);
            out.signaled = consumes % 128 == 0;
            out.ioNum = n;
            out.path = path.id;
            out.pin = path.connection.pin;
        }
        return debit;
    }
    void ReleaseQPInflight(QpDebit token) noexcept override
    {
        CHECK(token.pin && token.path.connId == 41);
        inflight -= static_cast<int>(token.ioNum);
        CHECK(inflight >= 0);
    }
};

struct Device final : Provider {
    int calls{};
    std::size_t lastSlots{};
    bool failMr{}, lostConnection{};
    bool failSend{};
    Status ResolveMemory(const SelectedPath& path, Range<const Buffer> in,
                         Range<MrUse> out) const override
    {
        CHECK(path.nic == 4 && path.protectionDomain == 2 && in.size == out.size);
        if (lostConnection) { return {StatusCode::CONNECTION_ERROR, {}}; }
        if (failMr) { return {StatusCode::BUFFER_NOT_REGISTERED, {}}; }
        for (std::size_t i = 0; i < in.size; ++i) { out.data[i] = {in.data[i], 50}; }
        return Status::OK();
    }
    Status AsyncSend(const SealedGroup& group, const MemAddr&, const MemAddr&) noexcept override
    {
        ++calls;
        lastSlots = group.slotCount;
        return {failSend ? StatusCode::IO_ERROR : StatusCode::OK, {}};
    }
    Status CheckWritersStopped(WRGroupId) const override { std::abort(); }
    Status Malloc(std::size_t, MemType, MemAddr&) override { std::abort(); }
    Status Free(MemType, MemAddr&) override { std::abort(); }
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

struct Storage final : Buffers {
    SGEBuffer image{};
    bool failEncode{}, failSeal{}, failGroup{};
    int remaining = 2048;
    bool open{};
    bool simulatePeer{};
    WRGroupId nextWr{};
    BufferLayout layout{};
    bool IsReserved(SlotKey) const override { return open; }
    const BufferLayout& Layout() const override { return layout; }
    Status AllocateSGEGroup(WorkerId w, OpenGroup& out) override
    {
        CHECK(!open);
        if (failGroup) { return {StatusCode::RESOURCE_BUSY, {}}; }
        open = true;
        out = {w, 2, nextWr, -1};
        nextWr ^= 1;
        return Status::OK();
    }
    Allocation AllocateSGEBuffer(OpenGroup& g, Range<Reservation> out) override
    {
        CHECK(open && out.size == 1);
        if (simulatePeer && g.curAllocSlot >= 0) {
            simulatePeer = false;
            return {{StatusCode::IN_PROGRESS, {}}, 0, true};
        }
        CHECK(remaining > 0);
        out.data[0] = {g.id, {g.wrGroupId, static_cast<SlotId>(++g.curAllocSlot)}, &image,
                       nullptr, 0};
        return {Status::OK(), 1, --remaining == 0};
    }
    Status PayloadLimit(Command, std::size_t mtu, std::size_t& n) const override
    {
        CHECK(mtu == 4096);
        n = 7;
        return Status::OK();
    }
    Status Encode(const SubBatch& b, const CommandMeta& meta, Range<const MrUse> mr,
                  const Reservation& slot) override
    {
        CHECK(meta.path.connId == 41 && meta.id == slot.response.slotId);
        if (b.request.command == Command::Load) { CHECK(mr.size == b.realIoNum); }
        return {failEncode ? StatusCode::INVALID_ARGUMENT : StatusCode::OK, {}};
    }
    void Rollback(OpenGroup& g, Range<const Reservation> list) noexcept override
    {
        CHECK(open);
        remaining += static_cast<int>(list.size);
        g.curAllocSlot -= static_cast<std::int32_t>(list.size);
        open = g.curAllocSlot != -1;
    }
    Status SealSGEGroup(OpenGroup& g, SealedGroup& out) override
    {
        CHECK(open);
        if (failSeal) { return {StatusCode::IO_ERROR, {}}; }
        out = {g.worker, g.id, g.wrGroupId, static_cast<std::size_t>(g.curAllocSlot + 1), nullptr};
        open = false;
        return Status::OK();
    }
    void ReleaseInflightWQE() noexcept override { ++remaining; }
    Status CheckWritersStopped(WRGroupId) const override { std::abort(); }
    Status ReleaseWRGroup(WRGroupId) override { std::abort(); }
    bool NextPublished(std::size_t, std::size_t, std::int64_t&, ResponseView&) override
    {
        std::abort();
    }
    void MarkProcessed(SlotKey) override { std::abort(); }

};

struct Bindings final : ResponseSlots {
    bool failBind{};
    std::vector<std::optional<CommandRecord>> pending{2 * kSlotsPerGroup};
    int withdrawals{};
    Status Associate(SlotKey k, CommandRecord&& r, QpDebit*& draft) override
    {
        if (failBind) { return {StatusCode::INVALID_ARGUMENT, {}}; }
        CHECK(!pending[k.wrGroupId * kSlotsPerGroup + k.slotId]);
        pending[k.wrGroupId * kSlotsPerGroup + k.slotId].emplace(std::move(r));
        draft = &pending[k.wrGroupId * kSlotsPerGroup + k.slotId]->debit;
        CHECK(!draft->pin);
        return Status::OK();
    }
    CommandRecord WithdrawDraft(SlotKey k) override { ++withdrawals; return Detach(k); }
    CommandRecord Detach(SlotKey key)
    {
        auto& binding = pending[key.wrGroupId * kSlotsPerGroup + key.slotId];
        auto r = std::move(binding.value());
        binding.reset();
        return r;
    }
    void SimulateCompletion(Paths& cm, Storage& bm)
    {
        for (auto& record : pending) {
            if (record) {
                cm.ReleaseQPInflight(std::move(record->debit));
                CHECK(cm.ReduceNodeWQE(10, 1).ok());
                record.reset();
                bm.ReleaseInflightWQE();
            }
        }
    }
};

void Exercise()
{
    Paths cm;
    Device dev;
    Storage bm;
    Bindings bindings;
    IoLimits limits{};
    limits.batchIo = 16;
    SendPipeline p(0, limits, cm, bm, bindings, dev, cm);
    const PathRequest load{10, Command::Load, {}};
    const PathRequest probe{10, Command::KeepAlive, Probe{10, {41, 3}}};
    ResolvedIo one{};
    auto ctx = std::make_shared<SubBatchContext>();
    ctx->results.resize(1);
    const SubBatch draft{load, 7, {}, {&one, 1}, 1};
    auto pin = Pin();
    const auto idle = pin.use_count();
    CHECK(p.SubmitBatch(draft, ctx).state == SubmitState::RolledBack);
    CHECK(p.GetBatchLimit(load).limit && pin.use_count() == idle + 1);
    p.CancelSelection();
    CHECK(pin.use_count() == idle && p.SubmitBatch(draft, ctx).state == SubmitState::RolledBack);
    CHECK(p.GetBatchLimit(load).limit);
    cm.nextQp = 6;  // A second selection would incorrectly switch paths.
    cm.debit = Availability::NoCredit;
    CHECK(p.SubmitBatch(draft, ctx).state == SubmitState::NoCredit);
    CHECK(cm.selections == 2 && cm.consumes == 1 && cm.consumed == 3);
    CHECK(pin.use_count() == idle && p.SubmitBatch(draft, ctx).state == SubmitState::RolledBack);
    cm.debit = Availability::Ready;
    CHECK(p.GetBatchLimit(load).limit);
    auto wrongNode = draft;
    wrongNode.request.node = 11;
    CHECK(p.SubmitBatch(wrongNode, ctx).state == SubmitState::RolledBack);
    CHECK(pin.use_count() == idle && cm.consumes == 1);
    CHECK(p.GetBatchLimit(load).limit);
    cm.selection = Availability::NoPath;
    CHECK(p.GetBatchLimit(load).availability == Availability::NoPath);
    CHECK(p.SubmitBatch(draft, ctx).state == SubmitState::RolledBack && pin.use_count() == idle);
    cm.selection = Availability::Ready;
    cm.nextQp = 3;
    auto limit = p.GetBatchLimit(load);
    CHECK(limit.limit == 7 && !cm.inflight);
    CHECK(p.GetBatchLimit({10, Command::Exist, {}}).limit == 4 && cm.admin == 1);
    CHECK(p.GetBatchLimit(probe).limit == 1 && cm.probes == 1);
    cm.selection = Availability::NoPath;
    CHECK(p.GetBatchLimit(load).availability == Availability::NoPath);
    cm.selection = Availability::NoCredit;
    CHECK(p.GetBatchLimit(load).availability == Availability::NoCredit);
    cm.selection = Availability::Ready;
    CHECK(p.GetBatchLimit(probe).limit == 1);
    cm.debit = Availability::StaleProbe;
    CHECK(p.SubmitBatch({probe, 0, {}, {}, 1},
                        std::make_shared<SubBatchContext>()).state == SubmitState::SkipProbe);
    auto submit = [&] {
        ResolvedIo io[2]{};
        auto ctx = std::make_shared<SubBatchContext>();
        ctx->results.resize(2);
        CHECK(p.GetBatchLimit(load).limit == 7);
        return p.SubmitBatch({load, 7, {}, {io, 2}, 2}, ctx);
    };
    cm.debit = Availability::NoCredit;
    CHECK(submit().state == SubmitState::NoCredit);
    cm.debit = Availability::Ready;
    dev.lostConnection = true;
    CHECK(submit().state == SubmitState::NoPath && !cm.inflight && !bm.open);
    dev.lostConnection = false;
    for (auto* fault : {&dev.failMr, &bm.failGroup, &bm.failEncode, &bindings.failBind}) {
        *fault = true;
        CHECK(submit().state == SubmitState::RolledBack);
        CHECK(cm.inflight == 0 && bm.remaining == 2048 && !bm.open && !dev.calls);
        *fault = false;
    }
    CHECK(submit().state == SubmitState::Grouped);
    CHECK(submit().state == SubmitState::Grouped);
    CHECK(cm.inflight == 4 && bm.remaining == 2046 && cm.commands == 2 && !cm.sends);
    const auto drafts = bindings.withdrawals;
    CHECK(drafts == 3);
    bm.failSeal = true;
    auto failed = p.Flush(FlushReason::NoPackableIoAfterRound);
    CHECK(bindings.withdrawals == drafts);
    CHECK(failed.state == FlushState::Pending && failed.affected.empty());
    CHECK(cm.inflight == 4 && bm.remaining == 2046 && bm.open && !dev.calls);
    bm.failSeal = false;
    auto retried = p.Flush(FlushReason::NoPackableIoAfterRound);
    CHECK(retried.state == FlushState::HandedOff && retried.affected.size() == 2);
    CHECK(dev.calls == 1 && cm.sends == 2 && cm.commands == 2);
    bindings.SimulateCompletion(cm, bm);
    CHECK(!cm.inflight && bm.remaining == 2048 && !cm.commands);
    dev.calls = 0;

    for (std::size_t i = 0; i < kSlotsPerGroup; ++i) {
        auto result = submit();
        CHECK(result.state == SubmitState::Grouped);
        CHECK(bm.image.meta[2] == std::byte(cm.consumes % 128 == 0));
        if (i + 1 == kSlotsPerGroup) {
            CHECK(result.flush.state == FlushState::HandedOff);
            CHECK(result.flush.affected.size() == kSlotsPerGroup);
        } else { CHECK(!dev.calls); }
    }
    CHECK(dev.calls == 1 && dev.lastSlots == 1024 && cm.inflight == 2048);
    bindings.SimulateCompletion(cm, bm);
    CHECK(bm.remaining == 2048 && !cm.inflight);

    dev.failSend = true;
    bm.remaining = 1;
    auto last = submit();
    CHECK(last.state == SubmitState::Grouped && last.flush.state == FlushState::HandedOff);
    CHECK(!last.flush.status.ok() && dev.calls == 2 && !bm.remaining && cm.inflight == 2);
    CHECK(!bm.open);
    CHECK(p.Flush(FlushReason::NoPackableIoAfterRound).state == FlushState::Empty);
    CHECK(dev.calls == 2 && cm.inflight == 2);
    bindings.SimulateCompletion(cm, bm);
    CHECK(bm.remaining == 1 && cm.inflight == 0);
    dev.failSend = false;
    bm.remaining = 2;
    CHECK(p.GetBatchLimit(probe).limit == 1);
    CHECK(p.SubmitBatch({probe, 0, {}, {}, 1},
                        std::make_shared<SubBatchContext>()).state == SubmitState::Grouped);
    const auto flushed = p.Flush(FlushReason::NoPackableIoAfterRound);
    CHECK(flushed.state == FlushState::HandedOff && flushed.probes.size() == 1);
    CHECK(dev.calls == 3 && dev.lastSlots == 1 && cm.inflight == 1);
    bindings.SimulateCompletion(cm, bm);
    CHECK(bm.remaining == 2 && cm.inflight == 0);
    // Another worker consumed the last credit between admissions. Publish the
    // old group, then admit this batch once when a credit becomes available.
    CHECK(submit().state == SubmitState::Grouped);
    bm.simulatePeer = true;
    const auto before = cm.consumes;
    auto both = submit();
    CHECK(both.state == SubmitState::Grouped && cm.consumes == before + 1);
    CHECK(both.priorFlush.state == FlushState::HandedOff && both.priorFlush.affected.size() == 1);
    CHECK(both.flush.state == FlushState::HandedOff && both.flush.affected.size() == 1);
    CHECK(both.priorFlush.affected.front() != both.flush.affected.front());
    CHECK(dev.calls == 5 && cm.inflight == 4 && bm.remaining == 0);
    bindings.SimulateCompletion(cm, bm);
    CHECK(bm.remaining == 2 && cm.inflight == 0);
    CHECK(bindings.withdrawals == drafts && !cm.commands && pin.use_count() == idle);
}
}  // namespace

int main() { Exercise(); }
