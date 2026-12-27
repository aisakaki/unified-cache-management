// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "detail.h"
#include "kv21/codec.h"
#include <algorithm>
#include <limits>
#include <new>
#include <thread>

namespace kv::v21 {
namespace {
using codec::Get;
using codec::Put;
constexpr std::size_t kBitmapOffset = 16;  // Host lab WRGroup metadata.
constexpr std::size_t kCountOffset = 4;
constexpr std::size_t kSendTimeOffset = 8;
constexpr std::size_t kResponsesOffset = kBitmapOffset + kSlotsPerGroup / 8;
static_assert(kResponsesOffset + sizeof(std::uint16_t) <= sizeof(WRGroup::meta));
constexpr std::size_t kMaxSendGroups = (std::size_t{1} << 16) / kResponseRatio;
Status Invalid(const char* reason) { return Status::Error(StatusCode::INVALID_ARGUMENT, reason); }
Status Busy(const char* reason) { return Status::Error(StatusCode::RESOURCE_BUSY, reason); }
std::size_t Groups(std::size_t wqe) { return wqe / kSlotsPerGroup + !!(wqe % kSlotsPerGroup); }
std::uint64_t Bit(WRGroupId id) { return std::uint64_t{1} << (id % 64); }
std::byte* Bytes(void* address) { return static_cast<std::byte*>(address); }
}  // namespace

BufferManager::BufferManager(Provider& provider) : state_(std::make_unique<State>(provider)) {}
BufferManager::~BufferManager() { (void)Shutdown(); }
const BufferLayout& BufferManager::Layout() const { return state_->layout; }

Status BufferManager::State::ValidateLayout(const IoLimits& opts) const
{
    constexpr auto maxSize = std::numeric_limits<std::size_t>::max();
    if (!opts.workersPerCore || !opts.sendCores ||
        opts.sendCores > maxSize / opts.workersPerCore) {
        return Invalid("invalid Worker count");
    }
    const auto workers = opts.sendCores * opts.workersPerCore;
    if (workers > 4096 / sizeof(RingProgress)) { return Invalid("ring overlaps response area"); }
    const auto groups = Groups(opts.maxInflightWqe) + workers;
    if (groups > kMaxSendGroups || groups > maxSize / sizeof(SGEGroup)) {
        return Invalid("group ID does not fit wire metadata or allocation size");
    }
    // With next(tail)==head denoting full, a one-group
    // ring can never accept a first command. Reject rather than spin forever.
    if (workers > groups / 2) { return Invalid("each ring needs at least two groups"); }
    return Status::OK();
}

Status BufferManager::Init(const IoLimits& opts)
{
    auto& s = *state_;
    if (s.initialized || s.layout.shareAddr.hostAddr || s.layout.mirrorAddr.hostAddr) {
        return Busy("buffer allocation still owned");
    }
    auto check = s.ValidateLayout(opts);
    if (!check.ok()) { return check; }
    const auto workers = opts.sendCores * opts.workersPerCore;
    auto& layout = s.layout;
    layout.groupCount = Groups(opts.maxInflightWqe) + workers;
    layout.wrGroupCount = layout.groupCount * kResponseRatio;
    layout.responseOffset = 4096;
    s.maxWqe = opts.maxInflightWqe;
    s.words = (layout.wrGroupCount + 63) / 64;
    auto fail = [&](Status cause) {
        auto cleanup = Shutdown();
        return cleanup.ok() ? cause : cleanup;
    };
    try {
        layout.rings.resize(workers);
        s.open.resize(workers);
        s.wrGroupBitmap = std::make_unique<std::atomic<std::uint64_t>[]>(s.words);
        for (std::size_t i = 0; i < s.words; ++i) { s.wrGroupBitmap[i].store(0); }
        s.responses = std::make_unique<State::HostResponseGroup[]>(layout.wrGroupCount);
        auto rc = s.provider.Malloc(layout.groupCount * sizeof(SGEGroup), MemType::Mirror,
                                    layout.mirrorAddr);
        if (!rc.ok()) { return fail(std::move(rc)); }
        rc = s.provider.Malloc(layout.responseOffset + layout.wrGroupCount * sizeof(WRGroup),
                               MemType::Share, layout.shareAddr);
        if (!rc.ok()) { return fail(std::move(rc)); }
        if (!layout.shareAddr.hostAddr || !layout.shareAddr.deviceAddr ||
            !layout.mirrorAddr.hostAddr || !layout.mirrorAddr.deviceAddr ||
            reinterpret_cast<std::uintptr_t>(layout.shareAddr.hostAddr) % alignof(RingProgress)) {
            return fail(Invalid("missing or misaligned provider allocation"));
        }
        for (WorkerId w = 0; w < workers; ++w) {
            auto* p = ::new (Bytes(layout.shareAddr.hostAddr) + w * sizeof(RingProgress))
                RingProgress{};
            const auto last = w + ((layout.groupCount - w - 1) / workers) * workers;
            p->head.groupId = p->tail.groupId = last;
            layout.rings[w] = {w, w, last, workers, p, opts.backend == Backend::CpuRoce ? p : nullptr};
        }
        for (std::size_t i = 0; i < layout.wrGroupCount; ++i) {
            ::new (Bytes(layout.shareAddr.hostAddr) + layout.responseOffset + i * sizeof(WRGroup))
                WRGroup{};
        }
        s.availableInflightWQE.store(s.maxWqe);
        s.initialized = true;
        return Status::OK();
    } catch (const std::bad_alloc&) {
        return fail(Busy("host metadata allocation failed"));
    }
}

Status BufferManager::Shutdown()
{
    auto& s = *state_;
    if (s.initialized) {
        if (s.availableInflightWQE.load() != s.maxWqe) { return Busy("unsettled WQEs"); }
        for (std::size_t i = 0; i < s.words; ++i) {
            if (s.wrGroupBitmap[i].load()) { return Busy("response group still owned"); }
        }
        for (auto& ring : s.layout.rings) {
            if (codec::LoadPosition(ring.host->head) != codec::LoadPosition(ring.host->tail)) {
                return Busy("send ring not consumed");
            }
        }
        s.initialized = false;
    }
    for (auto kind : {MemType::Share, MemType::Mirror}) {
        auto& mem = kind == MemType::Share ? s.layout.shareAddr : s.layout.mirrorAddr;
        if (mem.hostAddr || mem.deviceAddr) {
            auto rc = s.provider.Free(kind, mem);
            if (!rc.ok()) { return rc; }
            mem = {};
        }
    }
    s.layout = {};
    s.open.clear();
    s.wrGroupBitmap.reset();
    s.responses.reset();
    return Status::OK();
}

SGEGroup& BufferManager::State::Send(GroupId id) const noexcept
{
    return *reinterpret_cast<SGEGroup*>(Bytes(layout.mirrorAddr.hostAddr) + id * sizeof(SGEGroup));
}

Status BufferManager::State::ReleaseSGEGroup(WorkerId w, GroupId group)
{
    // The consumer has already finished head. It can be pre-filled, but cannot
    // be published as the tail while that would make a nonempty ring look empty.
    if (group % layout.rings.size() != w) { return Invalid("wrong ring owner"); }
    // Placement new starts the first lifetime as well as every later reuse.
    auto* raw = Bytes(layout.mirrorAddr.hostAddr) + group * sizeof(SGEGroup);
    ::new (raw) SGEGroup{};
    return Status::OK();
}

Status BufferManager::State::AllocateWRGroup(WRGroupId& out)
{
    for (std::size_t i = 0; i < words; ++i) {
        auto& word = wrGroupBitmap[i];
        auto observed = word.load(std::memory_order_relaxed);
        while (~observed) {
            const auto bit = static_cast<unsigned>(__builtin_ctzll(~observed));
            const auto index = 64 * i + bit;
            if (index >= layout.wrGroupCount) { break; }
            if (word.compare_exchange_weak(observed, observed | (std::uint64_t{1} << bit),
                                           std::memory_order_acq_rel)) {
                out = static_cast<WRGroupId>(index);
                return Status::OK();
            }
        }
    }
    return Busy("no response group");
}

void BufferManager::State::ClearResponse(WRGroupId id) noexcept
{
    auto& info = responses[id];
    info.published.store(false, std::memory_order_release);
    auto& wr = codec::Group(layout, id);
    std::memset(&wr, 0, sizeof(wr));
    wrGroupBitmap[id / 64].fetch_and(~Bit(id), std::memory_order_release);
}

Status BufferManager::AllocateSGEGroup(WorkerId w, OpenGroup& out)
{
    auto& s = *state_;
    if (!s.initialized || w >= s.open.size()) { return Invalid("unknown worker"); }
    if (s.open[w]) { return Busy("worker already owns an open group"); }
    const auto& ring = s.layout.rings[w];
    const auto tail = codec::LoadPosition(ring.host->tail);
    const GroupId group = tail == ring.lastSGEGroupId ? ring.firstSGEGroupId : tail + ring.stride;
    if (group > ring.lastSGEGroupId || group % ring.stride != w) { return Invalid("bad tail"); }
    WRGroupId response{};
    auto rc = s.AllocateWRGroup(response);
    while (rc.code == StatusCode::RESOURCE_BUSY) {
        std::this_thread::yield();
        rc = s.AllocateWRGroup(response);
    }
    if (!rc.ok()) { return rc; }
    rc = s.ReleaseSGEGroup(w, group);
    if (!rc.ok()) {
        s.ClearResponse(response);
        return rc;
    }
    auto* meta = s.Send(group).meta;
    Put(meta, static_cast<std::uint16_t>(group));
    Put(meta + 6, static_cast<std::uint16_t>(response));
    Put(meta + 8, static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(
        s.layout.shareAddr.deviceAddr) + s.layout.responseOffset + response * sizeof(WRGroup)));
    auto& wr = codec::Group(s.layout, response);
    Put(wr.meta, static_cast<std::uint16_t>(response));
    Put(wr.meta + 6, static_cast<std::uint16_t>(group));
    s.open[w] = response;
    out = {w, group, response, -1};
    return Status::OK();
}

bool BufferManager::State::IsOpen(const OpenGroup& g) const noexcept
{
    return initialized && g.worker < open.size() && open[g.worker] == g.wrGroupId &&
           g.id < layout.groupCount && g.id % open.size() == g.worker &&
           Get<std::uint16_t>(codec::Group(layout, g.wrGroupId).meta + 6) == g.id &&
           Get<std::uint16_t>(Send(g.id).meta + kCountOffset) == g.curAllocSlot + 1;
}

bool BufferManager::State::ConsumeInflightWQE(std::size_t n, bool nonempty, bool& exhausted)
{
    auto available = availableInflightWQE.load(std::memory_order_acquire);
    for (;;) {
        if (available < n) {
            // A different Worker may have taken the last credit. Let our producer
            // publish its current group before waiting, without dropping this batch.
            if (!available && nonempty) { return false; }
            std::this_thread::yield();
            available = availableInflightWQE.load(std::memory_order_acquire);
            continue;
        }
        if (availableInflightWQE.compare_exchange_weak(available, available - n,
                                                       std::memory_order_acq_rel)) {
            exhausted = available == n;
            return true;
        }
    }
}

Allocation BufferManager::AllocateSGEBuffer(OpenGroup& g, Range<Reservation> out)
{
    auto& s = *state_;
    if (!s.IsOpen(g) || !out.data || !out.size) { return {Invalid("bad slot request"), 0, false}; }
    const auto first = static_cast<std::size_t>(g.curAllocSlot + 1);
    const auto count = std::min(out.size, kSlotsPerGroup - first);
    if (!count) { return {Busy("group full"), 0, false}; }
    if (first > s.maxWqe || count > s.maxWqe - first) {
        return {Invalid("prefix exceeds WQE capacity while this group is open"), 0, false};
    }
    bool exhausted = false;
    if (!s.ConsumeInflightWQE(count, first != 0, exhausted)) {
        return {{StatusCode::IN_PROGRESS, {}}, 0, true};
    }
    auto& group = s.Send(g.id);
    auto& response = codec::Group(s.layout, g.wrGroupId);
    const auto address = Get<std::uint64_t>(group.meta + 8);
    for (std::size_t i = 0; i < count; ++i) {
        const auto slot = static_cast<SlotId>(first + i);
        out.data[i] = {g.id, {g.wrGroupId, slot}, &group.slots[slot], &response.slots[slot],
                       address + offsetof(WRGroup, slots) + slot * sizeof(WriteRsp) +
                           offsetof(WriteRsp, payload)};
    }
    g.curAllocSlot += static_cast<std::int32_t>(count);
    Put(group.meta + kCountOffset, static_cast<std::uint16_t>(first + count));
    Put(response.meta + kCountOffset, static_cast<std::uint16_t>(first + count));
    return {Status::OK(), count, exhausted};
}

void BufferManager::Rollback(OpenGroup& g, Range<const Reservation> tail) noexcept
{
    auto& s = *state_;
    if (!s.IsOpen(g) || (tail.size && !tail.data)) { return; }
    auto& send = s.Send(g.id);
    auto& wr = codec::Group(s.layout, g.wrGroupId);
    const auto end = static_cast<std::size_t>(g.curAllocSlot + 1);
    if (end < tail.size) { return; }
    const auto start = end - tail.size;
    for (std::size_t i = 0; i < tail.size; ++i) {
        const auto& r = tail.data[i];
        if (r.sendGroup != g.id || r.response.wrGroupId != g.wrGroupId ||
            r.response.slotId != start + i) {
            return;
        }
    }
    if (tail.size) {
        std::memset(send.slots + start, 0, sizeof(SGEBuffer) * tail.size);
        std::memset(wr.slots + start, 0, sizeof(WriteRsp) * tail.size);
        s.availableInflightWQE.fetch_add(tail.size);
    }
    g.curAllocSlot = static_cast<std::int32_t>(start) - 1;
    Put(send.meta + kCountOffset, static_cast<std::uint16_t>(start));
    Put(wr.meta + kCountOffset, static_cast<std::uint16_t>(start));
    // Lab convention: rolling back the final reservation also closes the pair.
    if (start == 0) {
        s.open[g.worker].reset();
        s.ClearResponse(g.wrGroupId);
    }
}

Status BufferManager::SealSGEGroup(OpenGroup& g, SealedGroup& out)
{
    auto& s = *state_;
    if (!s.IsOpen(g) || g.curAllocSlot < 0) { return Invalid("group empty or not owned"); }
    auto& response = s.responses[g.wrGroupId];
    const auto n = static_cast<std::size_t>(g.curAllocSlot + 1);
    // The producer must associate every slot with completion before sealing.
    auto& image = s.Send(g.id);
    auto& ring = *s.layout.rings[g.worker].host;
    while (codec::LoadPosition(ring.head) == g.id) {
        std::this_thread::sleep_for(std::chrono::microseconds(1));
    }
    response.sendTime = std::chrono::steady_clock::now();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        response.sendTime.time_since_epoch());
    Put(codec::Group(s.layout, g.wrGroupId).meta + kSendTimeOffset,
        static_cast<std::uint16_t>(elapsed.count()));
    Put(image.meta + 2, std::uint16_t{1});
    out = {g.worker, g.id, g.wrGroupId, n, &image};
    s.open[g.worker].reset();
    response.published.store(true, std::memory_order_release);
    codec::StorePosition(s.layout.rings[g.worker].host->tail, g.id);
    return Status::OK();
}

void BufferManager::ReleaseInflightWQE() noexcept
{
    state_->availableInflightWQE.fetch_add(1, std::memory_order_release);
}

Status BufferManager::CheckWritersStopped(WRGroupId group) const
{
    return state_->provider.CheckWritersStopped(group);
}

Status BufferManager::ReleaseWRGroup(WRGroupId group)
{
    auto& s = *state_;
    if (group >= s.layout.wrGroupCount || !s.responses[group].published.load()) {
        return Invalid("unpublished response");
    }
    auto& wr = codec::Group(s.layout, group);
    const auto count = Get<std::uint16_t>(wr.meta + kCountOffset);
    if (!count || count != Get<std::uint16_t>(wr.meta + kResponsesOffset)) {
        return Busy("partial response");
    }
    auto stopped = CheckWritersStopped(group);
    if (!stopped.ok()) { return stopped; }
    s.ClearResponse(group);
    return Status::OK();
}

bool BufferManager::IsReserved(SlotKey key) const
{
    const auto& s = *state_;
    const auto id = key.wrGroupId;
    // The sole producer owns the unpublished group and its mutable slot count.
    if (!s.initialized || id >= s.layout.wrGroupCount || key.slotId >= kSlotsPerGroup ||
        !(s.wrGroupBitmap[id / 64].load(std::memory_order_acquire) & Bit(id)) ||
        s.responses[id].published.load(std::memory_order_acquire)) {
        return false;
    }
    return key.slotId < Get<std::uint16_t>(codec::Group(s.layout, id).meta + kCountOffset);
}

bool BufferManager::NextPublished(std::size_t scanner, std::size_t scanners,
                                  std::int64_t& cursor, ResponseView& view)
{
    auto& s = *state_;
    if (!s.initialized || scanner >= scanners || scanner >= s.layout.wrGroupCount) { return false; }
    const auto n = 1 + (s.layout.wrGroupCount - scanner - 1) / scanners;
    const auto start = cursor < 0 ? 0 : (static_cast<std::size_t>(cursor) / scanners + 1) % n;
    for (std::size_t k = 0; k < n; ++k) {
        const auto group = static_cast<WRGroupId>(scanner + ((start + k) % n) * scanners);
        if (!(s.wrGroupBitmap[group / 64].load() & Bit(group)) ||
            !s.responses[group].published.load(std::memory_order_acquire)) { continue; }
        auto& wr = codec::Group(s.layout, group);
        cursor = group;
        view = {group, Get<std::uint16_t>(wr.meta + kCountOffset),
                Get<std::uint16_t>(wr.meta + kResponsesOffset), &wr, s.responses[group].sendTime,
                wr.meta + kBitmapOffset};
        return true;
    }
    return false;
}

void BufferManager::MarkProcessed(SlotKey key)
{
    auto* meta = codec::Group(state_->layout, key.wrGroupId).meta;
    auto& flag = meta[kBitmapOffset + key.slotId / 8];
    const auto mask = std::byte(1U << (key.slotId % 8));
    if ((flag & mask) != std::byte{}) { return; }
    flag |= mask;
    Put(meta + kResponsesOffset, static_cast<std::uint16_t>(
        Get<std::uint16_t>(meta + kResponsesOffset) + 1));
}

Status BufferManager::PayloadLimit(Command command, std::size_t mtu, std::size_t& limit) const
{
    limit = 0;
    if (!codec::Opcode(command)) { return Status::Error(StatusCode::UNSUPPORTED, "missing opcode"); }
    if (mtu < codec::kHeader) { return Invalid("MTU below command header"); }
    if (command == Command::KeepAlive) {
        limit = 1;
    } else {
        limit = std::min(codec::kMaxItems, (std::min(mtu, sizeof(SGEBuffer::payload)) -
                                         codec::kHeader) / codec::Stride(command));
    }
    return limit ? Status::OK() : Invalid("MTU cannot hold one entry");
}

Status BufferManager::Encode(const SubBatch& batch, const CommandMeta& meta, Range<const MrUse> uses,
                             const Reservation& slot)
{
    const auto op = batch.request.command;
    const bool probe = op == Command::KeepAlive;
    const auto n = batch.realIoNum;
    const auto stride = codec::Stride(op);
    if (!codec::Opcode(op) || !slot.send || !slot.writeRsp || !slot.responseDeviceAddress ||
        !n || n > codec::kMaxItems || meta.ioNum != n || meta.id != slot.response.slotId ||
        (probe ? (n != 1 || !batch.request.probe) : (batch.io.size != n || !batch.io.data)) ||
        (codec::IsData(op) && (!uses.data || uses.size != n))) {
        return Invalid("invalid command inputs");
    }
    auto* p = slot.send->payload;
    const auto flags = (std::uint32_t(meta.id) << 16) | (probe ? 0x2000U : 0x6000U);
    Put(p, flags | codec::Opcode(op));
    Put(p + 12, slot.responseDeviceAddress);
    // The lab provider owns the response mapping. DW5 remains zero; real hardware
    // needs its negotiated response MR key, not the business buffer MR.
    if (!probe) {
        Put(p + 4, batch.kvns);
        Put(p + 32, static_cast<std::uint32_t>(n * stride));
        Put(p + 36, std::uint32_t{1} << 24);
        Put(p + 40, static_cast<std::uint32_t>(n) | (op == Command::Exist ? 1U << 16 : 0U));
        for (std::size_t i = 0; i < n; ++i) {
            const auto& io = batch.io.data[i];
            if (io.kvns != batch.kvns) { return Invalid("mixed KVNS command"); }
            auto* e = p + codec::kHeader + i * stride;
            if (codec::IsData(op)) {
                const auto& region = io.buffer.region;
                if (!region.addr || !region.size || region.size > 0xffffffU ||
                    uses.data[i].range.region.addr != region.addr ||
                    uses.data[i].range.region.size != region.size) {
                    return Invalid("invalid registered range or 24-bit length");
                }
                Put(e, io.offset);
                Put(e + 20, region.addr);
                Put(e + 28, static_cast<std::uint32_t>(region.size));
                Put(e + 31, uses.data[i].mrKey);
                e[35] = std::byte{0x40};
                e += 4;
            }
            std::memcpy(e, io.key.data(), io.key.size());
        }
    }
    for (auto* m : {slot.send->meta, slot.writeRsp->meta}) {
        Put(m, meta.id);
        Put(m + 3, meta.path.connId);
        Put(m + 5, meta.path.qpId);
        Put(m + 6, static_cast<std::uint8_t>(n));
    }
    slot.send->meta[2] = std::byte(meta.signaled ? 1 : 0);
    return Status::OK();
}
}  // namespace kv::v21
