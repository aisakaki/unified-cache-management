// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include <algorithm>
#include "aiv_roce_provider_impl.h"
#include "buffer/host_wire.h"

namespace kvclient {
using namespace aiv_roce;
using namespace hostwire;

namespace {

void MarkGroupFence(AivRoceProviderImpl& state, const GroupView<SGEGroup>& image,
                    SlotId count) noexcept
{
    // Interleaved QPs share a group. Keep one last valid slot per actual path
    // without allocating, scanning the group backwards for each slot, or
    // inheriting a periodic signal on an earlier WQE.
    std::array<AivRoceProviderImpl::Path*, kSlotsPerGroup> touched;
    std::size_t n = 0;
    for (SlotId i = 0; i < count; ++i) {
        auto& slot = image.slots[i];
        slot.meta[kSignal] = std::byte{};
        if (slot.meta[kEncoded] == kRejected || !SendBytes(slot) ||
            SendBytes(slot) > kSgeBufferPayloadBytes) {
            continue;
        }
        const auto id = Path(slot.meta);
        auto it = state.conns.find(id.connId);
        if (it == state.conns.end() || id.qpId >= it->second->paths.size()) { continue; }
        auto& path = it->second->paths[id.qpId];
        if (path.tailSlot == kSlotsPerGroup) { touched[n++] = &path; }
        path.tailSlot = i;
    }
    for (std::size_t i = 0; i < n; ++i) {
        image.slots[touched[i]->tailSlot].meta[kSignal] = std::byte{1};
        touched[i]->tailSlot = kSlotsPerGroup;
    }
}

}  // namespace

StatusCode AivRoceProvider::AcquireCommandResources(PathId id, const SlotKey& slot,
                                                    const SubBatch& batch, CommandResources& keys)
{
    auto& s = *impl_;
    std::shared_lock life(s.lifetime);
    if (!s.running) { return StatusCode::NOT_INITIALIZED; }
    if (slot.wrGroupId >= s.layout.wrGroupCount || slot.slotId >= s.layout.sgesPerGroup) {
        return StatusCode::INVALID_ARGUMENT;
    }
    auto& rsp = s.responses[slot.wrGroupId * s.layout.sgesPerGroup + slot.slotId];
    rsp.token = 0;
    std::shared_ptr<AivRoceProviderImpl::Connection> conn;
    {
        std::lock_guard lock(s.control);
        auto it = s.conns.find(id.connId);
        if (it == s.conns.end() || id.qpId >= it->second->paths.size()) {
            return StatusCode::CONNECTION_ERROR;
        }
        conn = it->second;
    }
    auto limit = conn->limits.maxIo.find(batch.request.command);
    if (batch.request.node != conn->node || limit == conn->limits.maxIo.end() ||
        batch.realIoNum > limit->second) {
        return StatusCode::INVALID_ARGUMENT;
    }
    // The sole Worker assigned to this Node owns allocation on this QP.
    auto& token = conn->paths[id.qpId].nextToken;
    if (++token == 0) { ++token; }
    keys.token = token;
    keys.replyRkey = s.ports[conn->port].replies->rkey;
    if (keys.dataRkeys.size) {
        try {
            rsp.pinned.reserve(keys.dataRkeys.size);
        } catch (const std::bad_alloc&) {
            return StatusCode::RESOURCE_BUSY;
        }
        std::lock_guard lock(s.memory);
        for (std::size_t i = 0; i < keys.dataRkeys.size; ++i) {
            const auto& buffer = batch.io.data[i]->buffer;
            const auto it = s.registrations.find(buffer.handle);
            if (it == s.registrations.end() || it->second->retiring) {
                return StatusCode::BUFFER_NOT_REGISTERED;
            }
            const auto& registered = it->second->record.region;
            const auto& view = buffer.region;
            if (view.memoryType != kv::MemoryType::DEVICE || !view.size ||
                view.size > registered.size || view.addr < registered.addr ||
                view.addr - registered.addr > registered.size - view.size) {
                return StatusCode::BUFFER_NOT_REGISTERED;
            }
            if (conn->maxTransfer && view.size > conn->maxTransfer) {
                return StatusCode::INVALID_ARGUMENT;
            }
            keys.dataRkeys.data[i] = it->second->regions[conn->port]->rkey;
            rsp.pinned.push_back(it->second);
        }
    }
    rsp.token = keys.token;
    return StatusCode::OK;
}

bool AivRoceProvider::TryConfirm(WRGroupId group, SlotId slot, PathId) noexcept
{
    auto& s = *impl_;
    std::shared_lock life(s.lifetime);
    if (!s.running) { return false; }
    auto& response = Receiving(s.layout, group).slots[slot];
    auto& owner = s.responses[group * s.layout.sgesPerGroup + slot];
    // Acquisition precedes the WRGroup release store. The response scanner
    // can get here before AsyncSend has even started.
    std::unique_lock lock(s.control, std::try_to_lock);
    if (!lock) { return false; }
    if (Published(response.meta[kReady]) || !owner.token) { return true; }
    const auto* bytes = reinterpret_cast<const uint8_t*>(&response);
    const bool failed = __atomic_load_n(bytes + kFailureByte, __ATOMIC_ACQUIRE) != 0;
    const bool received = s.layout.replyReady(response, owner.token);
    if (received || failed) {
        owner.pinned.clear();
        owner.token = 0;
        if (received) {
            PublishReply(response);
        } else {
            Complete(response, StatusCode::CONNECTION_ERROR);
        }
    }
    return true;
}

bool AivRoceProviderImpl::CopyGroupAsync(Stream& stream, const SealedGroup& group) noexcept
{
    const auto stride = SGEGroup::Bytes(layout.sgesPerGroup);
    const auto offset = group.Id() * stride;
    auto* dst = static_cast<std::byte*>(layout.mirrorAddr.deviceAddr) + offset;
    auto* src = static_cast<const std::byte*>(layout.mirrorAddr.hostAddr) + offset;
    const auto bytes = SGEGroup::Bytes(group.SlotCount());
    // An arbitrary slot count need not give a 64-byte stride. Copy only
    // the unaligned part of the header synchronously, never a neighbor's data.
    const auto prefix = (64 - offset % 64) % 64;
    return (!prefix || CopyToDevice(dst, src, prefix)) &&
           CopyAsync(stream.copy, dst + prefix, src + prefix, bytes - prefix);
}

bool AivRoceProviderImpl::CopyTailAfterGroup(Stream& stream, const SealedGroup& group) noexcept
{
    // The Worker can update its Host tail again immediately. Each source
    // below is immutable for the full lifetime of the stream.
    auto* src = static_cast<const RingPosition*>(tails.hostAddr) + group.Id();
    auto* ring = static_cast<AivRing*>(rings.deviceAddr) + group.Worker();
    if (!CopyAsync(stream.copy, &ring->progress.tail, src, sizeof(*src))) { return false; }
    stream.published = group.Id();
    stream.pending = true;
    return true;
}

bool AivRoceProviderImpl::Stream::ReclaimRejected(RingPosition& head) noexcept
{
    // A failed publication poisons subsequent submissions on this stream.
    // Only skip the rejected suffix after every published group has retired
    // and H2D no longer holds a reference to the rejected Host image.
    if (!rejectedTail || *rejectedTail == published || Position(head) != published) { return true; }
    if (!Synchronize(copy)) { return false; }
    published = *rejectedTail;
    Advance(head, published);
    return true;
}

bool AivRoceProviderImpl::LaunchKernelIfNeeded() noexcept
{
    Event* available = nullptr;
    for (auto& event : pendingEvents) {
        if (event.pending) {
            const auto result = QueryEvent(event.handle);
            if (result == EventState::Failed) { return false; }
            event.pending = result != EventState::Complete;
        }
        if (!event.pending) { available = &event; }
    }
    if (!available) { return true; }
    bool launch = false;
    for (std::size_t i = 0; i < streams.size(); ++i) {
        auto& stream = streams[i];
        if (!stream.ReclaimRejected(layout.rings[i].host->head)) { return false; }
        // A kernel can time out while an H2D is in flight. Only launch again
        // for an unpublished copy, unfinished insertion or outstanding group fence.
        if (!stream.pending) {
            if (pendingEvents[0].pending || pendingEvents[1].pending ||
                stream.published == Position(layout.rings[i].host->head)) {
                continue;
            }
        } else if (!RecordEvent(stream.copied, stream.copy) ||
                   !WaitEvent(operatorStream, stream.copied)) {
            return false;
        }
        launch = true;
    }
    if (!launch) { return true; }
    if (!Launch(operatorStream, static_cast<AivRing*>(rings.deviceAddr), resources)) {
        return false;
    }
    if (!RecordEvent(available->handle, operatorStream)) { return false; }
    available->pending = true;
    for (auto& stream : streams) { stream.pending = false; }
    return true;
}

void AivRoceProviderImpl::Reject(const SealedGroup& group, StatusCode code) noexcept
{
    auto image = Sending(layout, group.Id());
    auto replies = Receiving(layout, group.ResponseGroupId());
    for (SlotId i = 0; i < group.SlotCount(); ++i) {
        auto& response = replies.slots[i];
        auto& owner = responses[group.ResponseGroupId() * layout.sgesPerGroup + i];
        owner.pinned.clear();
        owner.token = 0;
        if (image.slots[i].meta[kEncoded] == hostwire::kRejected) {
            Publish(response.meta[kReady], true);
        } else {
            Complete(response, code);
        }
    }
}

Status AivRoceProvider::AsyncSend(const SealedGroup& group, const MemAddr& mirror,
                                  const MemAddr& share) noexcept
{
    auto& s = *impl_;
    std::shared_lock life(s.lifetime);
    if (!s.running) { return {StatusCode::NOT_INITIALIZED, {}}; }
    const auto& layout = s.layout;
    if (!group.SlotCount() || group.SlotCount() > layout.sgesPerGroup ||
        group.Id() >= layout.groupCount || group.ResponseGroupId() >= layout.wrGroupCount ||
        group.Id() % layout.rings.size() != group.Worker()) {
        return {StatusCode::INVALID_ARGUMENT, {}};
    }
    ScopedContext scope(s.context);
    auto& stream = s.streams[group.Worker()];
    const auto& ring = layout.rings[group.Worker()];
    std::lock_guard lock(s.control);
    const bool valid = mirror.hostAddr == layout.mirrorAddr.hostAddr &&
                       mirror.deviceAddr == layout.mirrorAddr.deviceAddr &&
                       share.hostAddr == layout.shareAddr.hostAddr &&
                       share.deviceAddr == layout.shareAddr.deviceAddr;
    if (s.sendMode == SendMode::GroupFence) {
        MarkGroupFence(s, Sending(layout, group.Id()), group.SlotCount());
    }
    if (!scope || !valid || stream.rejectedTail || !s.CopyGroupAsync(stream, group) ||
        !s.CopyTailAfterGroup(stream, group)) {
        // No device tail was enqueued for this group. Reject its commands
        // immediately but keep driving earlier, already visible doorbells.
        const auto code = valid ? StatusCode::IO_ERROR : StatusCode::INVALID_ARGUMENT;
        stream.rejectedTail = group.Id();
        s.Reject(group, code);
        if (scope) { stream.ReclaimRejected(ring.host->head); }
        s.wake.notify_one();
        return {code, {}};
    }
    // The original image stays live until the device returns head. Only
    // publish local rejects here. The response scanner settles all commands.
    auto image = Sending(layout, group.Id());
    auto replies = Receiving(layout, group.ResponseGroupId());
    for (SlotId i = 0; i < group.SlotCount(); ++i) {
        if (image.slots[i].meta[kEncoded] == hostwire::kRejected) {
            auto& owner = s.responses[group.ResponseGroupId() * layout.sgesPerGroup + i];
            owner.pinned.clear();
            owner.token = 0;
            Publish(replies.slots[i].meta[kReady], true);
        }
    }
    if (!s.LaunchKernelIfNeeded()) {
        // The device tail may already be visible to a running kernel. It would
        // be unsafe to reject these slots. The watcher retries pending launches.
        s.wake.notify_one();
        return {StatusCode::IO_ERROR, {}};
    }
    return Status::OK();
}

}  // namespace kvclient
