// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "detail.h"
#include "kv21/codec.h"

namespace kv::v21 {
namespace {
Status Invalid(const char* reason) { return Status::Error(StatusCode::INVALID_ARGUMENT, reason); }
}  // namespace

WriteRspLooper::WriteRspLooper(PathControl& paths, Buffers& buffers,
                               NodeCredits& nodes, Provider& provider)
    : state_(std::make_unique<State>(paths, buffers, nodes, provider)) {}

WriteRspLooper::~WriteRspLooper() { state_->Join(); }

Status WriteRspLooper::Start(std::size_t count)
{
    auto& s = *state_;
    const auto groups = s.buffers.Layout().wrGroupCount;
    if (!count || !groups || !s.threads.empty()) { return Invalid("invalid scanner startup"); }
    try {
        s.bindings.resize(groups);
        s.scanners = std::make_unique<State::Scanner[]>(count);
        s.count = count;
        s.fault.store(StatusCode::OK);
        s.stopping.store(false);
        s.threads.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            s.threads.emplace_back(&State::Run, &s, i);
        }
    } catch (const std::exception&) {
        s.Join();
        return Status::Error(StatusCode::INTERNAL_ERROR, "scanner startup failed");
    }
    return Status::OK();
}

void WriteRspLooper::State::Join()
{
    stopping.store(true);
    for (auto& thread : threads) {
        if (thread.joinable()) { thread.join(); }
    }
    threads.clear();
    scanners.reset();
    count = 0;
    decltype(bindings){}.swap(bindings);  // Release the full preallocated table on shutdown.
}

Status WriteRspLooper::Stop()
{
    auto& s = *state_;
    // Producers have stopped. Check each partition under the same lock as ScanOnce.
    // Never discard a debit or a context still waiting for proof of quiescence.
    for (std::size_t i = 0; i < s.count; ++i) {
        std::lock_guard<std::mutex> guard(s.scanners[i].owner);
        if (!s.scanners[i].waitingForWriters.empty()) {
            return Status::Error(StatusCode::RESOURCE_BUSY, "response retirement incomplete");
        }
        for (std::size_t id = i; id < s.bindings.size(); id += s.count) {
            for (const auto& binding : s.bindings[id]) {
                if (binding) {
                    return Status::Error(StatusCode::RESOURCE_BUSY, "response still associated");
                }
            }
        }
    }
    s.Join();
    if (s.fault.load() != StatusCode::OK) {
        return Status::Error(s.fault.load(), "response scanner fault");
    }
    return Status::OK();
}

Status WriteRspLooper::Associate(SlotKey key, CommandRecord&& record, QpDebit*& draft)
{
    draft = nullptr;
    auto& s = *state_;
    if (key.wrGroupId >= s.bindings.size() || key.slotId >= kSlotsPerGroup ||
        !s.buffers.IsReserved(key) || !record.batch || record.debit.pin || record.debit.ioNum ||
        record.batch->completed.load() || record.batch->response) {
        return Invalid("association needs a reserved slot, a fresh batch and an empty debit");
    }
    auto& binding = s.bindings[key.wrGroupId][key.slotId];
    if (binding) { return Invalid("slot already bound"); }
    record.batch->response = key;
    binding.emplace(std::move(record));
    draft = &binding->debit;
    return Status::OK();
}

CommandRecord WriteRspLooper::WithdrawDraft(SlotKey key)
{
    if (!state_->buffers.IsReserved(key)) { return {}; }
    auto* record = state_->Lookup(key);
    if (!record || record->debit.pin) { return {}; }
    return state_->Detach(key);
}

CommandRecord* WriteRspLooper::State::Lookup(SlotKey key)
{
    if (key.wrGroupId >= bindings.size() || key.slotId >= kSlotsPerGroup) { return nullptr; }
    auto& slot = bindings[key.wrGroupId][key.slotId];
    return slot ? &*slot : nullptr;
}

CommandRecord WriteRspLooper::State::Detach(SlotKey key)
{
    auto* record = Lookup(key);
    if (!record) { return {}; }
    CommandRecord saved = std::move(*record);
    bindings[key.wrGroupId][key.slotId].reset();
    saved.batch->response.reset();
    return saved;
}

void WriteRspLooper::State::Run(std::size_t scanner)
{
    while (!stopping.load(std::memory_order_acquire)) {
        try {
            auto status = ScanOnce(scanner);
            if (!status.ok() && status.code != StatusCode::RESOURCE_BUSY &&
                status.code != StatusCode::IN_PROGRESS) {
                fault.store(status.code);
            }
        } catch (const std::exception&) {
            fault.store(StatusCode::INTERNAL_ERROR);
        }
        std::this_thread::yield();
    }
}

Status WriteRspLooper::ScanOnce(std::size_t scanner) { return state_->ScanOnce(scanner); }

Status WriteRspLooper::State::ScanOnce(std::size_t scanner)
{
    if (scanner >= count) { return Invalid("scanner outside partition"); }
    auto& local = scanners[scanner];
    std::lock_guard<std::mutex> guard(local.owner);
    ResponseView view{};
    if (!buffers.NextPublished(scanner, count, local.curWRGroupId, view)) { return Status::OK(); }
    if (!view.image || !view.responseBitmap || !view.slotNum || view.slotNum > kSlotsPerGroup ||
        view.rspNum > view.slotNum || view.id >= bindings.size() || view.id % count != scanner) {
        return Invalid("invalid published response group");
    }
    auto& waiting = local.waitingForWriters[view.id];
    // Reserve before any debit is detached so allocation failure cannot lose its owner.
    waiting.reserve(view.slotNum);
    Status firstError;
    const bool expired = std::chrono::steady_clock::now() - view.sendTime > std::chrono::seconds(1);
    for (std::size_t i = 0; i < view.slotNum; ++i) {
        const auto mask = std::byte(1U << (i % 8));
        if ((view.responseBitmap[i / 8] & mask) != std::byte{}) { continue; }
        const auto& response = view.image->slots[i];
        SlotKey key{view.id, static_cast<SlotId>(i)};
        if (!codec::Ready(response)) {
            if (expired) {
                auto rc = RequestTimeout(key);
                if (!rc.ok() && firstError.ok()) { firstError = std::move(rc); }
            }
            continue;
        }
        BatchRef batch;
        auto rc = Settle(key, response, batch);
        if (!rc.ok()) {
            if (firstError.ok()) { firstError = std::move(rc); }
            continue;
        }
        waiting.push_back(std::move(batch));
        ++view.rspNum;
    }
    if (view.rspNum == view.slotNum) {
        auto stopped = CheckReclaimable(view);
        if (!stopped.ok()) { return stopped; }
        auto rc = buffers.ReleaseWRGroup(view.id);
        if (!rc.ok()) { return rc; }
        // Only detached contexts are accessed here. The original slots may be reused.
        for (auto& batch : waiting) {
            batch->writersStopped.store(true, std::memory_order_release);
        }
        local.waitingForWriters.erase(view.id);
    }
    return firstError;
}

Status WriteRspLooper::State::RequestTimeout(SlotKey key)
{
    auto* record = Lookup(key);
    if (!record || !record->debit.pin) { return Invalid("timeout without an active command"); }
    if (record->errorRequested) { return Status::OK(); }
    const auto path = record->debit.path;
    QpState state{};
    auto rc = paths.GetQPState(path, state);
    if (!rc.ok()) { return rc; }
    if (state.channel == ChannelState::Active) {
        rc = paths.UpdateQPState(path, ChannelState::Draining);
        if (!rc.ok()) { return rc; }
    }
    // View deletion and watcher events can already have marked this QP Draining.
    // That is not evidence that the provider has flushed the original response.
    rc = provider.RequestQPError(path);
    if (rc.ok()) { record->errorRequested = true; }
    return rc;
}

Status WriteRspLooper::State::Decode(const WriteRsp& rsp, const CommandRecord& record,
                                     Range<IoResult> output) const
{
    const auto statusIndex = codec::Get<std::uint8_t>(rsp.payload + 1);
    const auto n = codec::Get<std::uint8_t>(rsp.payload + 2);
    if (statusIndex >= codec::kCodeCount || n > codec::kMaxItems ||
        (n && n != output.size)) { return Invalid("invalid response size or status"); }
    const auto command = codec::kCodes[statusIndex];
    if (command == StatusCode::OK && n != output.size) {
        return Invalid("missing per-IO results");
    }
    for (std::size_t i = 0; i < n; ++i) {
        const auto bits = codec::Get<std::uint8_t>(rsp.payload + codec::kResponseHeader + i);
        if ((bits & 63U) >= codec::kCodeCount) { return Invalid("invalid entry code"); }
        if (record.command == Command::Exist && codec::kCodes[bits & 63U] == StatusCode::OK &&
            !(bits & 128U)) { return Invalid("query missing a hit indicator"); }
    }
    for (std::size_t i = 0; i < output.size; ++i) {
        auto& item = output.data[i];
        item = {};
        if (!n) {
            item.code = command;
            continue;
        }
        const auto bits = codec::Get<std::uint8_t>(rsp.payload + codec::kResponseHeader + i);
        item.code = codec::kCodes[bits & 63U];
        if (bits & 128U) { item.exists = (bits & 64U) != 0; }
    }
    record.batch->commandStatus = command;
    return Status::OK();
}

Status WriteRspLooper::State::Settle(SlotKey key, const WriteRsp& rsp, BatchRef& completed)
{
    const auto* record = Lookup(key);
    if (!record) { return Invalid("published slot has no association"); }
    const auto& debit = record->debit;
    const auto& batch = record->batch;
    if (!batch || !debit.pin || batch->completed.load() ||
        codec::Get<SlotId>(rsp.meta) != key.slotId ||
        codec::Get<ConnectionId>(rsp.meta + 3) != debit.path.connId ||
        codec::Get<QpId>(rsp.meta + 5) != debit.path.qpId ||
        codec::Get<std::uint8_t>(rsp.meta + 6) != debit.ioNum ||
        batch->results.size() != (record->probe ? 0 : debit.ioNum)) {
        return Invalid("slot metadata does not match original reservation");
    }
    auto status = Decode(rsp, *record, {batch->results.data(), batch->results.size()});
    if (!status.ok()) { return status; }
    NodeId node{};
    status = paths.GetNodeId(debit.path.connId, node);
    if (!status.ok()) { return status; }
    status = nodes.ReduceNodeWQE(node, 1);
    if (!status.ok()) { return status; }
    auto settled = Detach(key);
    completed = std::move(settled.batch);
    completed->completed.store(true, std::memory_order_release);
    paths.ReleaseQPInflight(std::move(settled.debit));
    buffers.ReleaseInflightWQE();
    buffers.MarkProcessed(key);
    return Status::OK();
}

Status WriteRspLooper::State::CheckReclaimable(const ResponseView& view) const
{
    return buffers.CheckWritersStopped(view.id);
}
}  // namespace kv::v21
