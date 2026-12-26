#include "state.h"
#include <cstring>
#include <algorithm>
#include <array>

namespace kv::v21 {
using Code = StatusCode;

namespace {
constexpr std::size_t SenderFor(WorkerId worker, std::size_t workersPerCore)
{
    return worker / workersPerCore;
}
static_assert(SenderFor(0, 2) == 0 && SenderFor(1, 2) == 0 &&
              SenderFor(2, 2) == 1 && SenderFor(3, 2) == 1);
}  // namespace

// Sender holds the fake device mutex across identity checks and host data movement.
// This is a correctness model, not a performance implementation.
StatusCode LabProvider::State::Execute(const codec::Request& req, std::size_t sender,
                                       std::vector<IoResult>& results)
{
    auto found = links.find(req.path.connId);
    if (found == links.end() || req.path.qpId >= found->second.path.qps.size())
        return Code::CONNECTION_ERROR;
    auto& link = found->second;
    if (link.owner && *link.owner != sender) {
        ++controls->pathErrors;
        return Code::CONNECTION_ERROR;
    }
    link.owner = sender;
    if (req.command == Command::KeepAlive) {
        ++controls->probes;
        return Code::OK;
    }
    results.resize(req.io.size());
    for (std::size_t i=0; i<req.io.size(); ++i) {
        auto& outcome = results[i];
        const auto& item = req.io[i];
        DiskKey key{link.node,req.kvns,item.key};
        auto record = disk.find(key);
        outcome.code = Code::OK;
        if (req.command == Command::Exist) {
            outcome.exists = record != disk.end();
            continue;
        }
        if (req.command == Command::Delete) {
            if (record == disk.end()) outcome.code = Code::NOT_FOUND;
            else disk.erase(record);
            continue;
        }
        const auto& range = item.buffer.region;
        auto mr = std::find_if(regions.begin(),regions.end(),[&](const auto& pair) {
            const auto& r = pair.second;
            return r.keys.at(link.path.nic-1) == req.mrKeys.at(i) && range.addr >= r.region.addr &&
                   range.size <= r.region.size && range.addr-r.region.addr <= r.region.size-range.size;
        });
        if (mr == regions.end()) { outcome.code = Code::BUFFER_NOT_REGISTERED; continue; }
        auto bytes = reinterpret_cast<std::byte*>(static_cast<std::uintptr_t>(range.addr));
        const std::uint64_t end = item.offset + range.size;
        if (req.command == Command::Store) {
            if (end > 64ULL*1024*1024) { outcome.code = Code::INVALID_ARGUMENT; continue; }
            auto& value = disk[key];
            if (value.size() < end) value.resize(static_cast<std::size_t>(end));
            std::memcpy(value.data()+item.offset,bytes,range.size);
        } else if (req.command == Command::Load) {
            if (record == disk.end()) { outcome.code = Code::NOT_FOUND; continue; }
            if (end > record->second.size()) { outcome.code = Code::INVALID_ARGUMENT; continue; }
            std::memcpy(bytes,record->second.data()+item.offset,range.size);
        } else outcome.code = Code::UNSUPPORTED;
    }
    return Code::OK;
}

Status LabProvider::AsyncSend(const SealedGroup& group, const MemAddr& mirror, const MemAddr& share) noexcept
{
    auto& s = *state_;
    std::unique_lock<std::mutex> lock(s.mutex);
    if (!s.running || !group.image || !group.slotCount || group.slotCount > kSlotsPerGroup ||
        group.worker >= s.layout.rings.size() || group.wrGroupId >= s.writing.size() ||
        group.id >= s.layout.groupCount || s.writing[group.wrGroupId]) {
        return {Code::INVALID_ARGUMENT,{}};  // This would violate the caller's sealed-group invariant.
    }
    s.writing[group.wrGroupId] = 1;
    ++s.controls->writers;
    const auto number = ++s.controls->groups;
    auto& q = s.queues[SenderFor(group.worker, s.limits.workersPerCore)];
    if (!s.stop && q.size < q.slots.size()) {
        const bool rejected = mirror.hostAddr != s.layout.mirrorAddr.hostAddr ||
                              share.hostAddr != s.layout.shareAddr.hostAddr ||
                              s.controls->failAsyncAt == number;
        q.slots[(q.front+q.size)%q.slots.size()] = {group,rejected};
        ++q.size;
        lock.unlock();
        s.work.notify_all();
        return {rejected ? Code::IO_ERROR : Code::OK,{}};
    }
    for (std::size_t i=0; i<group.slotCount; ++i)
        codec::Publish(codec::Response(s.layout,{group.wrGroupId,static_cast<SlotId>(i)}),Code::IO_ERROR);
    // Do not advance over an earlier queued group when the queue itself is unavailable.
    s.writing[group.wrGroupId] = 0;
    --s.controls->writers;
    return {Code::IO_ERROR,{}};
}

void LabProvider::Sender(std::size_t id)
{
    auto& s = *state_;
    for (;;) {
        SealedGroup group{};
        bool rejected{};
        {
            std::unique_lock<std::mutex> lock(s.mutex);
            auto& q = s.queues[id];
            s.work.wait(lock,[&]{return s.stop || q.size;});
            if (!q.size) return;
            auto job = q.slots[q.front];
            q.front = (q.front+1)%q.slots.size();
            --q.size;
            group = job.group;
            rejected = job.rejected;
        }
        if (s.controls->pauseSender) {
            ++s.controls->senderPaused;
            while (s.controls->pauseSender) std::this_thread::sleep_for(std::chrono::milliseconds(1));
            --s.controls->senderPaused;
        }
        if (rejected) {
            // Ordered failure marker consumes the host position, but never a device tail.
            std::lock_guard<std::mutex> lock(s.mutex);
            if (s.backend==Backend::NpuRoce) s.device[group.worker].blocked=true;
            for (std::size_t i=0;i<group.slotCount;++i) {
                auto& rsp=codec::Response(s.layout,{group.wrGroupId,static_cast<SlotId>(i)});
                ++s.controls->commands;
                ++s.controls->failed;
                if (codec::Publish(rsp,Code::IO_ERROR)) ++s.controls->responses;
            }
            codec::StorePosition(s.layout.rings[group.worker].host->head,group.id);
            s.writing[group.wrGroupId]=0;
            --s.controls->writers;
            continue;
        }
        const auto ms = s.controls->delayMs.load();
        if (ms) std::this_thread::sleep_for(std::chrono::milliseconds(ms));
        Consume(group, id);
    }
}

void LabProvider::Consume(const SealedGroup& group, std::size_t sender)
{
    auto& s = *state_;
    auto& stats = *s.controls;
    auto& ring = s.layout.rings[group.worker];
    auto* image = Stage(group,ring);
    struct Reply { Code code{Code::IO_ERROR}; std::vector<IoResult> items; };
    std::array<Reply,kSlotsPerGroup> replies;
    std::set<std::pair<ConnectionId,QpId>> touched;
    for (std::size_t i=0; i<group.slotCount; ++i) {
        auto& reply = replies[i];
        const auto sequence = ++stats.commands;
        if (!image) continue;
        try {
            codec::Request req{};
            auto rc = codec::DecodeRequest(image->slots[i],req);
            if (!rc.ok()) { reply.code = rc.code; continue; }
            const auto& rsp = codec::Response(s.layout,{group.wrGroupId,static_cast<SlotId>(i)});
            if (req.responseAddress != reinterpret_cast<std::uintptr_t>(rsp.payload)) continue;
            stats.ios += req.ioNum;
            auto peak = stats.maxBatch.load();
            while (peak < req.ioNum && !stats.maxBatch.compare_exchange_weak(peak,req.ioNum)) {}
            if (stats.failPostAt == sequence) continue;
            if (req.signaled) ++stats.signaled;
            touched.emplace(req.path.connId,req.path.qpId);
            if (stats.busyAt == sequence) { reply.code = Code::CQE_RESOURCE_BUSY; continue; }
            std::lock_guard<std::mutex> lock(s.mutex);
            reply.code = s.Execute(req, sender, reply.items);
        } catch (...) {
            reply.items.clear();
            reply.code = Code::INTERNAL_ERROR;
        }
    }
    stats.doorbells += touched.size();
    ReleaseRead(group,ring);  // No access to group.image after this release.
    const bool reverse = stats.reverseReplies.load();
    for (std::size_t j=0; j<group.slotCount; ++j) {
        auto i = reverse ? group.slotCount-1-j : j;
        auto& rsp = codec::Response(s.layout,{group.wrGroupId,static_cast<SlotId>(i)});
        auto& r = replies[i];
        if (r.code != Code::OK) ++stats.failed;
        if (codec::Publish(rsp,r.code,{r.items.data(),r.items.size()})) ++stats.responses;
        else ++stats.pathErrors;
        if (stats.duplicate && !codec::Publish(rsp,Code::IO_ERROR)) ++stats.duplicateRejected;
    }
    std::lock_guard<std::mutex> lock(s.mutex);
    s.writing[group.wrGroupId] = 0;
    --stats.writers;
}
}  // namespace kv::v21
