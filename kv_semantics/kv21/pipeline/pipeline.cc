// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "detail.h"
#include <algorithm>

namespace kv::v21 {
namespace {
Status Invalid(const char* why) { return Status::Error(StatusCode::INVALID_ARGUMENT, why); }
SubmitResult Unavailable(Availability why)
{
    switch (why) {
        case Availability::NoCredit:
            return {SubmitState::NoCredit, Status::Error(StatusCode::RESOURCE_BUSY, "QP full"), {}};
        case Availability::NoPath:
            return {SubmitState::NoPath, Status::Error(StatusCode::CONNECTION_ERROR, "no path"), {}};
        case Availability::StaleProbe:
            return {SubmitState::SkipProbe, Status::Error(StatusCode::CANCELED, "probe stale"), {}};
        default: return {SubmitState::RolledBack, Invalid("invalid selection"), {}};
    }
}
bool SameRequest(const PathRequest& a, const PathRequest& b)
{
    if (a.node != b.node || a.command != b.command || !!a.probe != !!b.probe) { return false; }
    return !a.probe || (a.probe->node == b.probe->node &&
                         a.probe->target.connId == b.probe->target.connId &&
                         a.probe->target.qpId == b.probe->target.qpId);
}
template<typename T>
void ReserveNext(std::vector<T>& v)
{
    if (v.size() == v.capacity()) { v.reserve(v.size() ? 2 * v.size() : 1); }
}
}  // namespace

SendPipeline::SendPipeline(WorkerId worker, const IoLimits& opts, PathControl& paths,
                           Buffers& buffers, ResponseSlots& slots, Provider& provider)
    : state_(std::make_unique<State>(worker, opts, paths, buffers, slots, provider)) {}

SendPipeline::~SendPipeline()
{
    // The Worker normally flushes first. Never send in the destructor.
    if (state_->curSGEGroup) { state_->RevertUnpublishedGroup(); }
}

BatchLimit SendPipeline::GetBatchLimit(const PathRequest& request)
{
    auto& s = *state_;
    BatchLimit out{};
    s.selection.reset();
    SelectedPath selected{};
    if (request.probe) {
        if (request.command != Command::KeepAlive || request.node != request.probe->node) {
            out.error = Invalid("inconsistent probe target");
            return out;
        }
        out.availability = s.paths.CheckProbe(*request.probe, std::chrono::steady_clock::now(),
                                               selected);
    } else {
        if (!s.limits.batchIo || request.command == Command::KeepAlive) {
            out.error = Invalid("missing batch limit or directed path");
            return out;
        }
        ConnectionChoice choice{};
        out.availability = s.paths.SelectConnection(request, choice);
        if (out.availability != Availability::Ready) { return out; }
        out.availability = choice.useAdmin
            ? s.paths.SelectAdminQP(choice, selected)
            : s.paths.SelectQP(choice, s.limits.batchIo, selected);
    }
    if (out.availability != Availability::Ready) { return out; }
    if (!selected.availableIo) {
        out.availability = request.probe ? Availability::StaleProbe : Availability::NoCredit;
        return out;
    }
    std::size_t mtuLimit{};
    auto rc = s.buffers.PayloadLimit(request.command, selected.mtuBytes, mtuLimit);
    if (!rc.ok()) {
        out.availability = Availability::Unknown;
        out.error = std::move(rc);
        return out;
    }
    out.limit = request.probe ? 1 : std::min({s.limits.batchIo, selected.diskLimit,
                                               selected.availableIo, mtuLimit});
    if (!out.limit) {
        out.availability = Availability::Unknown;
        out.error = Invalid("zero negotiated limit");
        return out;
    }
    s.selection.emplace(State::Selection{request, std::move(selected), out.limit});
    return out;
}

Status SendPipeline::State::PrepareCommand(const SelectedPath& selected, const SubBatch& batch,
                                           const BatchRef& context)
{
    const bool probe = batch.request.probe.has_value();
    if (!context || context->response || context->completed.load() ||
        context->results.size() != (probe ? 0 : batch.realIoNum) ||
        (probe ? (batch.realIoNum != 1 || batch.request.probe->target.connId != selected.id.connId ||
                  batch.request.probe->target.qpId != selected.id.qpId)
               : (batch.io.size != batch.realIoNum || !batch.io.data))) {
        return Invalid("batch context, IO count or probe target mismatch");
    }
    ReserveNext(report.affected);
    if (probe) { ReserveNext(report.probes); }
    regions.clear();
    resolved.clear();
    if (batch.request.command == Command::Load || batch.request.command == Command::Store) {
        regions.reserve(batch.realIoNum);
        resolved.resize(batch.realIoNum);
        for (std::size_t i = 0; i < batch.realIoNum; ++i) {
            regions.push_back(batch.io.data[i].buffer);
        }
        return provider.ResolveMemory(selected, {regions.data(), regions.size()},
                                      {resolved.data(), resolved.size()});
    }
    return Status::OK();
}

void SendPipeline::State::UndoLast(Reservation& slot, QpDebit&& debit) noexcept
{
    buffers.Rollback(*curSGEGroup, {&slot, 1});
    if (pending.empty()) { curSGEGroup.reset(); }
    paths.ReleaseQPInflight(std::move(debit));
}

FlushReport SendPipeline::State::RevertUnpublishedGroup()
{
    for (const auto& slot : pending) {
        auto record = bindings.Withdraw(slot.response);
        paths.ReleaseQPInflight(std::move(record.debit));
    }
    buffers.Rollback(*curSGEGroup, {pending.data(), pending.size()});
    pending.clear();
    curSGEGroup.reset();
    report.state = FlushState::Reverted;
    return std::exchange(report, FlushReport{});
}

void SendPipeline::CancelSelection() noexcept
{
    state_->selection.reset();
}

SubmitResult SendPipeline::SubmitBatch(const SubBatch& batch, const BatchRef& context)
{
    auto& s = *state_;
    // A failed submit cannot leave a stale connection pin for a subsequent batch.
    auto selection = std::exchange(s.selection, std::nullopt);
    if (!selection || !SameRequest(selection->request, batch.request) ||
        !batch.realIoNum || batch.realIoNum > selection->limit) {
        return {SubmitState::RolledBack, Invalid("selection does not cover this command"), {}};
    }
    const auto& path = selection->path;
    try {
        auto ready = s.PrepareCommand(path, batch, context);
        // The selected connection can disappear before the MR lookup. Leave IO
        // queued for the Worker's normal no-path recheck in this case.
        if (ready.code == StatusCode::CONNECTION_ERROR) {
            return {SubmitState::NoPath, std::move(ready), {}};
        }
        if (!ready.ok()) { return {SubmitState::RolledBack, std::move(ready), {}}; }
    } catch (const std::bad_alloc&) {
        return {SubmitState::RolledBack, {StatusCode::RESOURCE_BUSY, {}}, {}};
    }

    QpDebit debit;
    auto available = s.paths.ConsumeQPInflight(batch.request, path, batch.realIoNum,
                                               std::chrono::steady_clock::now(), debit);
    if (available != Availability::Ready) { return Unavailable(available); }
    SubmitResult out{};
    Reservation slot{};
    Allocation allocation{};
    auto reject = [&](Status failure) {
        if (s.curSGEGroup && s.pending.empty()) {
            s.buffers.Rollback(*s.curSGEGroup, {});
            s.curSGEGroup.reset();
        }
        s.paths.ReleaseQPInflight(std::move(debit));
        out.state = SubmitState::RolledBack;
        out.status = std::move(failure);
        return std::move(out);
    };
    try {
        for (;;) {
            if (!s.curSGEGroup) {
                OpenGroup opened{};
                auto rc = s.buffers.AllocateSGEGroup(s.worker, opened);
                if (!rc.ok()) { return reject(std::move(rc)); }
                s.curSGEGroup = opened;
            }
            allocation = s.buffers.AllocateSGEBuffer(*s.curSGEGroup, {&slot, 1});
            if (allocation.allocated == 1 && allocation.status.ok()) { break; }
            if (allocation.exhaustedWqe && !allocation.allocated && !s.pending.empty() &&
                allocation.status.code == StatusCode::IN_PROGRESS) {
                out.priorFlush = Flush(FlushReason::InstanceWqeExhausted);
                // Flush moved the old report. Reserve before acquiring the next slot.
                ReserveNext(s.report.affected);
                if (batch.request.probe) { ReserveNext(s.report.probes); }
                continue;
            }
            if (allocation.allocated == 1) {
                s.buffers.Rollback(*s.curSGEGroup, {&slot, 1});
                if (s.pending.empty()) { s.curSGEGroup.reset(); }
            }
            return reject(std::move(allocation.status));
        }
    } catch (const std::bad_alloc&) {
        return reject({StatusCode::RESOURCE_BUSY, {}});
    }

    CommandRecord record{std::move(debit), batch.request.command, context, batch.request.probe};
    Status rc;
    try {
        const CommandMeta meta{slot.response.slotId, path.id, batch.realIoNum, record.debit.signaled};
        rc = s.buffers.Encode(batch, meta, {s.resolved.data(), s.resolved.size()}, slot);
        if (rc.ok()) { rc = s.bindings.Associate(slot.response, std::move(record)); }
    } catch (const std::bad_alloc&) {
        rc = {StatusCode::RESOURCE_BUSY, {}};
    }
    if (!rc.ok()) {
        s.UndoLast(slot, std::move(record.debit));
        out.state = SubmitState::RolledBack;
        out.status = std::move(rc);
        return out;
    }
    // No allocation between successful association and recording its rollback data.
    context->timeoutPath = path.id;
    s.pending.push_back(slot);
    s.report.affected.push_back(context);
    if (batch.request.probe) { s.report.probes.push_back(*batch.request.probe); }
    out.state = SubmitState::Grouped;
    out.status = Status::OK();
    if (s.pending.size() == kSlotsPerGroup) {
        out.flush = Flush(FlushReason::GroupFull);
    } else if (allocation.exhaustedWqe) {
        out.flush = Flush(FlushReason::InstanceWqeExhausted);
    }
    return out;
}

FlushReport SendPipeline::Flush(FlushReason reason)
{
    auto& s = *state_;
    CancelSelection();
    if (s.pending.empty()) { return {FlushState::Empty, Status::OK(), {}, {}}; }
    if (reason == FlushReason::GroupFull && s.pending.size() != kSlotsPerGroup) {
        return {FlushState::Unknown, Invalid("group is not full"), {}, {}};
    }
    SealedGroup sealed{};
    const auto& layout = s.buffers.Layout();
    // Only associated slots enter pending. BM does not own the binding table.
    Status rc;
    try {
        rc = s.pending.size() == static_cast<std::size_t>(s.curSGEGroup->curAllocSlot + 1)
            ? s.buffers.SealSGEGroup(*s.curSGEGroup, sealed)
            : Invalid("unassociated slot at seal");
    } catch (const std::bad_alloc&) {
        rc = {StatusCode::RESOURCE_BUSY, {}};
    }
    if (!rc.ok()) {
        auto reverted = s.RevertUnpublishedGroup();
        reverted.status = std::move(rc);
        return reverted;
    }
    // The provider owns even an immediate failure. Nothing in P can undo a published tail.
    s.report.status = s.provider.AsyncSend(sealed, layout.mirrorAddr, layout.shareAddr);
    s.report.state = FlushState::HandedOff;
    s.pending.clear();
    s.curSGEGroup.reset();
    return std::exchange(s.report, FlushReport{});
}
}  // namespace kv::v21
