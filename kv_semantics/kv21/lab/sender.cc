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

// No QP control path waits for the simulated disk or a user-buffer copy.
StatusCode LabProvider::State::Execute(const codec::Request& req, NodeId node, std::uint64_t nic,
                                       std::vector<IoResult>& results)
{
    std::lock_guard<std::mutex> lock(diskMutex);
    if (req.command == Command::KeepAlive) {
        ++controls->probes;
        return Code::OK;
    }
    results.resize(req.io.size());
    for (std::size_t i=0; i<req.io.size(); ++i) {
        auto& outcome = results[i];
        const auto& item = req.io[i];
        DiskKey key{node,req.kvns,item.key};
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
            return r.keys.at(nic-1) == req.mrKeys.at(i) && range.addr >= r.region.addr &&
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
    // Retain the provider link from handoff through its final response write.
    // Paired WR metadata remains valid even after the send ring wraps.
    for (std::size_t i=0; i<group.slotCount; ++i) {
        auto& rsp = codec::Response(s.layout,{group.wrGroupId,static_cast<SlotId>(i)});
        auto link = s.links.find(codec::Get<ConnectionId>(rsp.meta+3));
        if (link != s.links.end()) ++link->second.sendRefs;
    }
    s.writing[group.wrGroupId] = group.slotCount;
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
    // A closed queue does not transfer a position past earlier groups.
    for (std::size_t i=0; i<group.slotCount; ++i) {
        ++s.controls->commands;
        s.Publish(group.wrGroupId, static_cast<SlotId>(i), Code::IO_ERROR);
    }
    return {Code::IO_ERROR,{}};
}

void LabProvider::State::Publish(WRGroupId group, SlotId slot, Code code, Range<const IoResult> items)
{
    auto& rsp = codec::Response(layout,{group,slot});
    auto link = links.find(codec::Get<ConnectionId>(rsp.meta+3));
    if (link != links.end() && link->second.sendRefs) --link->second.sendRefs;
    if (code != Code::OK) ++controls->failed;
    if (codec::Publish(rsp,code,items)) ++controls->responses;
    else ++controls->pathErrors;
    if (controls->duplicate && !codec::Publish(rsp, Code::IO_ERROR)) ++controls->duplicateRejected;
    if (--writing[group] == 0) --controls->writers;
}

void LabProvider::State::Reclaim(std::size_t count)
{
    if (!count) return;
    controls->sqOutstanding -= count;
    controls->sqReclaimed += count;
}

void LabProvider::State::CompleteLocal(const CQE& event)
{
    ++controls->localCQEs;
    Reclaim(event.reclaimed);
    // A successful local CQE must never touch a response slot, even if the
    // corresponding WRGroup has already been reused.
    if (event.status == Code::OK) return;
    ++controls->errorCQEs;
    if (event.status == Code::CONNECTION_ERROR) ++controls->flushed;
    Publish(event.group, event.slot, event.status);
}

void LabProvider::CQELooper(WorkerId worker)
{
    auto& s = *state_;
    auto& queue = s.completions[worker];
    std::unique_lock<std::mutex> lock(s.mutex);
    for (;;) {
        s.work.wait(lock,[&]{return s.postingDone || !queue.empty();});
        if (queue.empty()) return;
        s.CompleteLocal(queue.front());
        queue.pop_front();
    }
}

void LabProvider::State::FlushHeld(const PathId* path)
{
    for (auto it=held.begin(); it != held.end();) {
        if (path && (it->path.connId != path->connId || it->path.qpId != path->qpId)) {
            ++it;
            continue;
        }
        // The model no longer has a remote writer for this slot. An accepted
        // error request alone is never sufficient evidence of this condition.
        --controls->heldResponses;
        CompleteLocal({0, Code::CONNECTION_ERROR, it->group, it->slot});
        it = held.erase(it);
    }
}

void LabProvider::DrainErrors()
{
    auto& s = *state_;
    std::unique_lock<std::mutex> lock(s.mutex);
    for (;;) {
        s.work.wait(lock,[&]{return s.postingDone || !s.errorRequests.empty();});
        if (s.errorRequests.empty()) {
            s.FlushHeld(nullptr);  // No sender or device thread can post any more.
            return;
        }
        const auto path = s.errorRequests.front();
        s.errorRequests.pop_front();
        auto it = s.links.find(path.connId);
        if (it != s.links.end() && path.qpId < it->second.local.size()) {
            auto& qp = it->second.local[path.qpId];
            qp.error = true;
            s.Reclaim(qp.outstanding);
            qp.outstanding = 0;
        }
        s.FlushHeld(&path);
        s.work.notify_all();
    }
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
        // Fault injection must not prevent quiescence or an actual QP drain.
        auto interrupted = [&] {
            if (s.stop) return true;
            for (std::size_t i=0; i<group.slotCount; ++i) {
                const auto* meta = group.image->slots[i].meta;
                auto link = s.links.find(codec::Get<ConnectionId>(meta+3));
                auto qp = codec::Get<QpId>(meta+5);
                if (link == s.links.end() || qp >= link->second.local.size() ||
                    link->second.local[qp].error) return true;
            }
            return false;
        };
        if (s.controls->pauseSender) {
            std::unique_lock<std::mutex> lock(s.mutex);
            ++s.controls->senderPaused;
            while (s.controls->pauseSender && !interrupted())
                s.work.wait_for(lock,std::chrono::milliseconds(1));
            --s.controls->senderPaused;
        }
        const auto ms = s.controls->delayMs.load();
        if (ms) {
            std::unique_lock<std::mutex> lock(s.mutex);
            s.work.wait_for(lock, std::chrono::milliseconds(ms), interrupted);
        }
        auto& ring = s.layout.rings[group.worker];
        if (rejected && s.backend == Backend::NpuRoce) s.device[group.worker].blocked = true;
        const auto* image = rejected ? nullptr : Stage(group,ring);
        if (s.backend == Backend::CpuRoce) {
            Consume(group,id,image);
            continue;
        }
        // The copy stream has published tail or recorded an ordered failure.
        // Event accounting is per launch, not per AIV core.
        std::lock_guard<std::mutex> lock(s.mutex);
        s.staged[id].push_back({group,!image});
        if (s.pending <= 1) {
            ++s.controls->kernelLaunches;
            ++s.controls->pendingEvents;
            if (++s.pending == 1) {
                ++s.generation;
                s.activeCores = s.cores.size();
            }
        }
        s.work.notify_all();
    }
}

// Host model of a serial operator stream. Each launch runs all configured cores.
// A core exits on its own idle timeout. Only the last core completes the event.
void LabProvider::Kernel(std::size_t core)
{
    using namespace std::chrono;
    auto& s = *state_;
    std::size_t generation = 0;
    auto& ready = s.staged[core];
    std::unique_lock<std::mutex> lock(s.mutex);
    for (;;) {
        s.work.wait(lock,[&]{return s.generation != generation || (s.copiesDone && !s.pending);});
        if (s.generation == generation) return;
        generation = s.generation;
        while (s.controls->pauseKernel && !s.stop) s.work.wait_for(lock,milliseconds(1));
        auto idle = steady_clock::now();
        const auto first = core * s.limits.workersPerCore;
        const auto end = first + s.limits.workersPerCore;
        for (std::size_t i=first; i<end; ++i) s.device[i].consecutiveEmpty = 0;
        for (;;) {
            if (ready.empty()) {
                bool allIdle = true;
                for (std::size_t i=first; i<end; ++i) {
                    auto& device = s.device[i];
                    const auto head = codec::LoadPosition(device.progress.head);
                    auto tail = codec::LoadPosition(device.progress.tail);
                    if (head == tail && ++device.consecutiveEmpty % 10 == 0) {
                        // An acquire reread models visibility only, not hardware DCCI.
                        tail = codec::LoadPosition(device.progress.tail);
                        ++s.controls->tailRefreshes;
                    }
                    if (head != tail) device.consecutiveEmpty = 0;
                    if (device.consecutiveEmpty < 10) allIdle = false;
                }
                if (allIdle && steady_clock::now()-idle >= milliseconds(1)) break;
                s.work.wait_for(lock,microseconds(10),[&]{return !ready.empty();});
                continue;
            }
            auto job = ready.front();
            ready.pop_front();
            lock.unlock();
            const auto& g = job.group;
            const auto* base = static_cast<const std::byte*>(s.layout.mirrorAddr.deviceAddr);
            const auto* image = reinterpret_cast<const SGEGroup*>(base + g.id*sizeof(SGEGroup));
            const auto* ring = s.layout.rings[g.worker].device;
            const auto& layout = s.layout.rings[g.worker];
            const auto head = codec::LoadPosition(ring->head);
            const auto next = head == layout.lastSGEGroupId ? layout.firstSGEGroupId : head+layout.stride;
            if (!job.rejected && (head == codec::LoadPosition(ring->tail) || next != g.id)) {
                ++s.controls->pathErrors;
                job.rejected = true;
            }
            Consume(g,core,job.rejected ? nullptr : image);
            lock.lock();
            s.device[g.worker].consecutiveEmpty = 0;
            idle = steady_clock::now();
        }
        if (--s.activeCores == 0) {
            ++s.controls->kernelExits;
            --s.controls->pendingEvents;
            if (--s.pending) {
                ++s.generation;
                s.activeCores = s.cores.size();
            }
            s.work.notify_all();
        }
    }
}

void LabProvider::Consume(const SealedGroup& group, std::size_t sender, const SGEGroup* image)
{
    auto& s = *state_;
    auto& stats = *s.controls;
    const bool npu = s.backend == Backend::NpuRoce;
    struct CommandState {
        codec::Request request{};
        NodeId node{};
        std::uint64_t nic{};
        Code status{Code::IO_ERROR};
        std::size_t reclaimed{};
        bool local{}, held{}, posted{}, busy{}, delegated{};
        std::vector<IoResult> results;
    };
    std::array<CommandState,kSlotsPerGroup> batch;
    std::set<std::pair<ConnectionId,QpId>> touched;
    for (std::size_t i=0; i<group.slotCount; ++i) {
        auto& cmd = batch[i];
        const auto seq = ++stats.commands;
        if (!image) continue;
        try {
            auto& req = cmd.request;
            auto rc = codec::DecodeRequest(image->slots[i],req);
            if (!rc.ok()) { cmd.status = rc.code; continue; }
            const auto& rsp = codec::Response(s.layout,{group.wrGroupId,static_cast<SlotId>(i)});
            if (req.responseAddress != reinterpret_cast<std::uintptr_t>(rsp.payload)) continue;
            stats.ios += req.ioNum;
            auto peak = stats.maxBatch.load();
            while (peak < req.ioNum && !stats.maxBatch.compare_exchange_weak(peak,req.ioNum)) {}
            std::lock_guard<std::mutex> lock(s.mutex);
            auto link = s.links.find(req.path.connId);
            if (link == s.links.end() || req.path.qpId >= link->second.local.size()) {
                cmd.status = Code::CONNECTION_ERROR;
                continue;
            }
            auto& qp = link->second.local[req.path.qpId];
            if (qp.owner && *qp.owner != sender) {
                ++stats.pathErrors;
                cmd.status = Code::CONNECTION_ERROR;
                continue;
            }
            qp.owner = sender;
            if (qp.error) {
                cmd.local = true;
                cmd.status = Code::CONNECTION_ERROR;
                continue;
            }
            if (stats.failPostAt == seq) {
                ++stats.postErrors;
                if (npu) {
                    // A failed device post alone does not authorize a synthetic
                    // response. Only a nonzero CQE or a subsequent flush does.
                    ++stats.npuCQPolls;
                    cmd.local = stats.failCQEAt == seq;
                    cmd.held = !cmd.local;
                }
                continue;
            }
            touched.emplace(req.path.connId,req.path.qpId);
            cmd.node = link->second.node;
            cmd.nic = link->second.path.nic;
            cmd.posted = true;
            ++qp.outstanding;
            ++stats.sqOutstanding;
            if (req.signaled) ++stats.signaled;
            const bool failed = stats.failCQEAt == seq;
            cmd.local = req.signaled || failed;
            if (cmd.local) {
                cmd.reclaimed = qp.outstanding;
                qp.outstanding = 0;
            }
            cmd.status = failed ? Code::IO_ERROR : Code::OK;
            cmd.held = !failed && stats.holdResponseAt == seq;
            cmd.busy = stats.busyAt == seq;
        } catch (...) {
            cmd.status = Code::INTERNAL_ERROR;
        }
    }
    // Host release fence only. Real hardware requires the corresponding device barrier.
    std::atomic_thread_fence(std::memory_order_release);
    stats.doorbells += touched.size();
    ReleaseRead(group,s.layout.rings[group.worker],image != nullptr);
    // All SQEs now contain independent request information. Do not read group.image again.
    for (std::size_t i=0; i<group.slotCount; ++i) {
        auto& cmd = batch[i];
        if (cmd.local) {
            State::CQE event{cmd.reclaimed,cmd.status,group.wrGroupId,static_cast<SlotId>(i)};
            std::lock_guard<std::mutex> lock(s.mutex);
            if (npu) s.CompleteLocal(event);
            else {
                s.completions[group.worker].push_back(event);
                s.work.notify_all();
            }
            if (cmd.status != Code::OK) {
                cmd.delegated = true;  // The CQE owns the only error write.
                continue;
            }
        }
        if (cmd.held) {
            std::lock_guard<std::mutex> lock(s.mutex);
            auto path = cmd.request.path;
            const auto link = s.links.find(path.connId);
            if (link == s.links.end() || path.qpId >= link->second.local.size() ||
                link->second.local[path.qpId].error) {
                s.CompleteLocal({0,Code::CONNECTION_ERROR,group.wrGroupId,static_cast<SlotId>(i)});
            } else {
                s.held.push_back({path,group.wrGroupId,static_cast<SlotId>(i)});
                ++stats.heldResponses;
            }
        } else if (cmd.posted) {
            try {
                cmd.status = cmd.busy ? Code::CQE_RESOURCE_BUSY :
                    s.Execute(cmd.request, cmd.node, cmd.nic, cmd.results);
            } catch (...) {
                cmd.results.clear();
                cmd.status = Code::INTERNAL_ERROR;
            }
        }
    }
    const bool reverse = stats.reverseReplies.load();
    for (std::size_t j=0; j<group.slotCount; ++j) {
        const auto i = reverse ? group.slotCount-1-j : j;
        const auto& cmd = batch[i];
        if (cmd.held || cmd.delegated) continue;
        std::lock_guard<std::mutex> lock(s.mutex);
        s.Publish(group.wrGroupId,static_cast<SlotId>(i),cmd.status,{cmd.results.data(),cmd.results.size()});
    }
}
}  // namespace kv::v21
