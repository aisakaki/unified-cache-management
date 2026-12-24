// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "detail.h"
#include "kv21/codec.h"

namespace kv::v21 {
namespace {
Status Invalid(const char* reason) { return Status::Error(StatusCode::INVALID_ARGUMENT, reason); }
}  // namespace

WriteRspLooper::WriteRspLooper(ResponseSlots& table, PathControl& paths, Buffers& buffers)
    : state_(std::make_unique<State>(table, paths, buffers)) {}

WriteRspLooper::~WriteRspLooper() { (void)Stop(); }

Status WriteRspLooper::Start(std::size_t count)
{
    auto& s = *state_;
    if (!count || !s.threads.empty()) { return Invalid("invalid scanner startup"); }
    for (std::size_t i = 0; i < s.count; ++i) {
        if (!s.scanners[i].waitingForWriters.empty()) {
            return Status::Error(StatusCode::RESOURCE_BUSY, "cannot repartition active scanners");
        }
    }
    try {
        s.scanners = std::make_unique<State::Scanner[]>(count);
        s.count = count;
        s.fault.store(StatusCode::OK);
        s.stopping.store(false);
        s.threads.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            s.threads.emplace_back(&State::Run, &s, i);
        }
    } catch (const std::exception&) {
        (void)Stop();
        return Status::Error(StatusCode::INTERNAL_ERROR, "scanner startup failed");
    }
    return Status::OK();
}

Status WriteRspLooper::Stop()
{
    auto& s = *state_;
    s.stopping.store(true);
    for (auto& thread : s.threads) {
        if (thread.joinable()) { thread.join(); }
    }
    s.threads.clear();
    if (s.fault.load() != StatusCode::OK) {
        return Status::Error(s.fault.load(), "response scanner fault");
    }
    for (std::size_t i = 0; i < s.count; ++i) {
        if (!s.scanners[i].waitingForWriters.empty()) {
            return Status::Error(StatusCode::RESOURCE_BUSY, "response retirement incomplete");
        }
    }
    return Status::OK();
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
    if (!slots.NextPublished(scanner, count, local.curWRGroupId, view)) { return Status::OK(); }
    if (!view.image || !view.responseBitmap || !view.slotNum || view.slotNum > kSlotsPerGroup ||
        view.rspNum > view.slotNum || view.id % count != scanner) {
        return Invalid("invalid published response group");
    }
    auto& waiting = local.waitingForWriters[view.id];
    // Reserve before any debit is detached so allocation failure cannot lose its owner.
    waiting.reserve(view.slotNum);
    Status firstError;
    for (std::size_t i = 0; i < view.slotNum; ++i) {
        const auto mask = std::byte(1U << (i % 8));
        if ((view.responseBitmap[i / 8] & mask) != std::byte{}) { continue; }
        const auto& response = view.image->slots[i];
        if (!codec::Ready(response)) { continue; }
        SlotKey key{view.id, static_cast<SlotId>(i)};
        auto batch = slots.Lookup(key).batch;
        auto rc = Settle(key, response);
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

Status WriteRspLooper::State::Settle(SlotKey key, const WriteRsp& rsp)
{
    const auto& record = slots.Lookup(key);
    const auto& debit = record.debit;
    const auto& batch = record.batch;
    if (!batch || !debit.pin || batch->completed.load() ||
        codec::Get<SlotId>(rsp.meta) != key.slotId ||
        codec::Get<ConnectionId>(rsp.meta + 3) != debit.path.connId ||
        codec::Get<QpId>(rsp.meta + 5) != debit.path.qpId ||
        codec::Get<std::uint8_t>(rsp.meta + 6) != debit.ioNum ||
        batch->results.size() != (record.probe ? 0 : debit.ioNum)) {
        return Invalid("slot metadata does not match original reservation");
    }
    auto status = Decode(rsp, record, {batch->results.data(), batch->results.size()});
    if (!status.ok()) { return status; }
    batch->completed.store(true, std::memory_order_release);
    auto settled = slots.Detach(key);
    paths.ReleaseQPInflight(std::move(settled.debit));
    buffers.ReleaseInflightWQE();
    slots.MarkProcessed(key);
    return Status::OK();
}

Status WriteRspLooper::State::CheckReclaimable(const ResponseView& view) const
{
    return buffers.CheckWritersStopped(view.id);
}
}  // namespace kv::v21
