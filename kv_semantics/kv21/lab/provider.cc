#include "state.h"
#include <algorithm>
#include <cstring>
#include <new>

namespace kv::v21 {
namespace {
using Code = StatusCode;
using Lock = std::lock_guard<std::mutex>;
Status Bad(const char* msg) { return Status::Error(Code::INVALID_ARGUMENT, msg); }
Status Offline() { return Status::Error(Code::NOT_INITIALIZED, "transport stopped"); }
bool Covers(const MemoryRegion& base, const MemoryRegion& r)
{
    return r.size && r.addr >= base.addr && r.size <= base.size && r.addr - base.addr <= base.size - r.size;
}
void* Alloc(std::size_t n) { return ::operator new(n, std::align_val_t{64}, std::nothrow); }
void Dealloc(void* p) { ::operator delete(p, std::align_val_t{64}); }
}

LabProvider::LabProvider(Backend b, std::shared_ptr<LabControls> c) : state_(new State(b,std::move(c))) {}
LabProvider::~LabProvider()
{
    Shutdown();
    for (auto& item : state_->allocations) {
        if (item.second.device != item.first) Dealloc(item.second.device);
        Dealloc(item.first);
    }
}

Status LabProvider::Init(const IoLimits& opts, const ConnectionOptions& config)
{
    auto& s = *state_;
    Lock lock(s.mutex);
    if (!s.controls) return Status::Error(Code::UNSUPPORTED, "no hardware plugin in reference build");
    if (s.initialized) return Status::Error(Code::RESOURCE_BUSY, "already initialized");
    if (opts.backend != s.backend || !opts.sendCores || !opts.workersPerCore ||
        opts.sendCores > 256 || opts.workersPerCore > 256 || !config.dataQps ||
        config.dataQps > 255 || !config.maxInflightIo || config.sources.empty()) return Bad("limits");
    s.limits = opts;
    s.config = config;
    s.stop = false;
    s.initialized = true;
    return Status::OK();
}

Status LabProvider::Start(const BufferLayout& layout)
{
    auto& s = *state_;
    std::unique_lock<std::mutex> lock(s.mutex);
    if (!s.initialized || s.running) return Bad("invalid start");
    if (layout.rings.size() != s.limits.sendCores * s.limits.workersPerCore ||
        !layout.groupCount || !layout.wrGroupCount || layout.responseOffset != 4096 ||
        !layout.shareAddr.hostAddr ||
        !layout.mirrorAddr.hostAddr || !layout.mirrorAddr.deviceAddr) return Bad("buffer layout");
    for (std::size_t i=0; i<layout.rings.size(); ++i) {
        if (!layout.rings[i].host || layout.rings[i].worker != i) return Bad("ring mapping");
    }
    s.layout = layout;
    s.writing.assign(layout.wrGroupCount,0);
    s.queues.assign(s.limits.sendCores, {});
    s.staged.assign(s.limits.sendCores, {});
    s.completions.assign(layout.rings.size(), {});
    s.pending = s.generation = s.activeCores = 0;
    s.copiesDone = s.postingDone = false;
    for (auto& q : s.queues) q.slots.resize(layout.groupCount);
    s.device.clear();
    s.device.resize(layout.rings.size());
    for (auto& ring : s.layout.rings) {
        if (s.backend != Backend::NpuRoce) continue;
        ring.device = &s.device[ring.worker].progress;
        codec::StorePosition(ring.device->head,codec::LoadPosition(ring.host->head));
        codec::StorePosition(ring.device->tail,codec::LoadPosition(ring.host->tail));
    }
    s.running = true;
    s.stop = false;
    try {
        s.errorDrainer = std::thread(&LabProvider::DrainErrors, this);
        if (s.backend == Backend::CpuRoce) {
            for (WorkerId i=0; i<layout.rings.size(); ++i)
                s.pollers.emplace_back(&LabProvider::CQELooper, this, i);
        } else {
            for (std::size_t i=0; i<s.queues.size(); ++i)
                s.cores.emplace_back(&LabProvider::Kernel, this, i);
        }
        for (std::size_t i=0; i<s.queues.size(); ++i) s.senders.emplace_back(&LabProvider::Sender,this,i);
    } catch (...) {
        lock.unlock();
        Quiesce();
        return Status::Error(Code::INTERNAL_ERROR,"sender creation");
    }
    return Status::OK();
}

Status LabProvider::Quiesce()
{
    auto& s = *state_;
    {
        Lock lock(s.mutex);
        s.stop = true;
        if (s.controls) s.controls->pauseSender = false;
    }
    s.work.notify_all();
    for (auto& thread : s.senders) if (thread.joinable()) thread.join();
    s.senders.clear();
    {
        Lock lock(s.mutex);
        s.copiesDone = true;
    }
    s.work.notify_all();
    for (auto& thread : s.cores) if (thread.joinable()) thread.join();
    s.cores.clear();
    {
        Lock lock(s.mutex);
        s.postingDone = true;
    }
    s.work.notify_all();
    for (auto& thread : s.pollers) if (thread.joinable()) thread.join();
    s.pollers.clear();
    if (s.errorDrainer.joinable()) s.errorDrainer.join();
    Lock lock(s.mutex);
    for (auto& link : s.links) {
        for (auto& qp : link.second.local) {
            s.Reclaim(qp.outstanding);
            qp.outstanding = 0;
        }
    }
    // Only in the host model: all sender threads are joined. Even a group whose
    // enqueue failed has no readers now. Do not infer this from a device timeout.
    if (s.running) for (auto& ring : s.layout.rings)
        codec::StorePosition(ring.host->head,codec::LoadPosition(ring.host->tail));
    s.running = false;
    return Status::OK();
}
Status LabProvider::Shutdown()
{
    auto& s = *state_;
    Quiesce();
    Lock lock(s.mutex);
    if (s.controls) {
        s.controls->linksAtShutdown += s.links.size();
        s.controls->connections = 0;
        s.controls->mappings = 0;
    }
    s.links.clear();
    s.regions.clear();
    s.queues.clear();
    s.events.clear();
    s.disk.clear();
    s.initialized = false;
    return Status::OK();
}
Status LabProvider::CreateConnection(const ConnectionSpec& spec, NegotiatedPath& result)
{
    auto& s = *state_;
    Lock lock(s.mutex);
    if (!s.initialized || s.stop) return Offline();
    if (s.controls->failConnect.load()) {
        --s.controls->failConnect;
        return Status::Error(Code::CONNECTION_ERROR,"injected connect error");
    }
    const auto& sources = s.config.sources;
    auto it = std::find_if(sources.begin(),sources.end(),[&](const auto& item) {
        return item.endpoint.ip == spec.source.endpoint.ip && item.gidIndex == spec.source.gidIndex;
    });
    if (it == sources.end() || s.links.count(spec.id)) return Bad("source or connection");
    NegotiatedPath path{};
    path.nic = 1 + static_cast<std::uint64_t>(it - sources.begin());
    path.protectionDomain = 100 + path.nic;
    path.mtuBytes = 4096;
    for (Command c : {Command::Exist,Command::Load,Command::Store,Command::Delete,
                      Command::GetCustomInfo,Command::KeepAlive})
        path.maxIo[c] = c == Command::KeepAlive ? 1 : codec::kMaxItems;
    for (std::size_t i=0; i<s.config.dataQps; ++i)
        path.qps.push_back({static_cast<QpId>(i),false,s.config.maxInflightIo});
    if (spec.target == Target::M900 && s.config.adminQp)
        path.qps.push_back({static_cast<QpId>(path.qps.size()),true,s.config.maxInflightIo});
    s.links.emplace(spec.id, State::Link{spec.node,path,std::vector<State::LocalQP>(path.qps.size())});
    result = std::move(path);
    s.controls->lastCreated = spec.id;
    ++s.controls->connections;
    return Status::OK();
}
Status LabProvider::DeleteConnection(ConnectionId id)
{
    auto& s = *state_;
    Lock lock(s.mutex);
    const auto it = s.links.find(id);
    if (it == s.links.end()) return Status::Error(Code::NOT_FOUND,"connection");
    if (it->second.sendRefs || std::any_of(it->second.local.begin(),it->second.local.end(),
            [](const auto& qp) { return qp.requested && !qp.error; }))
        return Status::Error(Code::RESOURCE_BUSY, "connection still in use");
    for (const auto& qp : it->second.local) s.Reclaim(qp.outstanding);
    s.links.erase(it);
    --s.controls->connections;
    ++s.controls->disconnects;
    return Status::OK();
}
Status LabProvider::RequestQPError(PathId path)
{
    auto& s = *state_;
    Lock lock(s.mutex);
    if (!s.running || s.stop) return Offline();
    auto link = s.links.find(path.connId);
    if (link == s.links.end() || path.qpId >= link->second.local.size())
        return Status::Error(Code::NOT_FOUND, "QP");
    auto& qp = link->second.local[path.qpId];
    if (qp.requested) return Status::OK();
    s.errorRequests.push_back(path);
    qp.requested = true;
    ++s.controls->qpErrorRequests;
    s.work.notify_all();
    return Status::OK();
}
Status LabProvider::InjectEvent(QpEvent event)
{
    Lock lock(state_->mutex);
    if (!state_->links.count(event.path.connId)) return Bad("event path");
    state_->events.push_back(event);
    return Status::OK();
}
Status LabProvider::PollQPEvent(QpEvent& e)
{
    Lock lock(state_->mutex);
    if (state_->events.empty()) return {Code::IN_PROGRESS,{}};
    e = state_->events.front();
    state_->events.pop_front();
    ++state_->controls->eventsConsumed;
    return Status::OK();
}
Status LabProvider::CheckWritersStopped(WRGroupId id) const
{
    Lock lock(state_->mutex);
    if (id >= state_->writing.size()) return Bad("WR group id");
    return state_->writing[id] ? Status{Code::IN_PROGRESS,{}} : Status::OK();
}

Status LabProvider::Malloc(std::size_t bytes, MemType type, MemAddr& memory)
{
    auto& s = *state_;
    Lock lock(s.mutex);
    if (!s.initialized || !bytes) return Bad("allocation");
    void* host = Alloc(bytes);
    if (!host) return Status::Error(Code::RESOURCE_BUSY,"host allocation");
    auto* device = (type == MemType::Mirror && s.backend == Backend::NpuRoce) ? Alloc(bytes) : host;
    if (!device) {
        Dealloc(host);
        return Status::Error(Code::RESOURCE_BUSY,"mirror allocation");
    }
    try {
        s.allocations.emplace(host,State::Allocation{type,bytes,device});
    } catch (...) {
        if (device != host) Dealloc(device);
        Dealloc(host);
        return Status::Error(Code::RESOURCE_BUSY,"allocation registry");
    }
    memory = {host,device};
    ++s.controls->allocated;
    return Status::OK();
}
Status LabProvider::Free(MemType type, MemAddr& memory)
{
    auto& s = *state_;
    Lock lock(s.mutex);
    auto it = s.allocations.find(memory.hostAddr);
    if (it == s.allocations.end() || it->second.kind != type || it->second.device != memory.deviceAddr)
        return Bad("allocation owner");
    if (s.running) return Status::Error(Code::RESOURCE_BUSY,"not quiescent");
    if (memory.hostAddr != memory.deviceAddr) Dealloc(memory.deviceAddr);
    Dealloc(memory.hostAddr);
    s.allocations.erase(it);
    memory = {};
    --s.controls->allocated;
    return Status::OK();
}

Status LabProvider::RegisterRegions(Range<const MemoryRegion> input, std::vector<RegisteredMemory>& out,
                                    std::vector<RegistrationOutcome>& details)
{
    auto& s = *state_;
    std::scoped_lock lock(s.mutex, s.diskMutex);
    if (!s.initialized || s.stop) return Offline();
    out.clear();
    details.clear();
    if (!input.size || !input.data) return Bad("regions required");
    std::vector<State::Registration> prepared;
    for (std::size_t i=0; i<input.size; ++i) {
        const auto& reg = input.data[i];
        if (reg.memoryType == MemoryType::DEVICE || !reg.addr || !reg.size ||
            reg.size-1 > UINT64_MAX-reg.addr)
            return Status::Error(Code::BUFFER_NOT_SUPPORTED,"invalid host region");
    }
    for (std::size_t i=0; i<input.size; ++i) {
        State::Registration reg{input.data[i],{}};
        auto handle = s.nextHandle++;
        for (std::size_t j=1; j<=s.config.sources.size(); ++j) {
            if (s.controls->failNic == j) {
                auto err = Status::Error(Code::IO_ERROR,"injected registration failure");
                for (auto& item : details) item.rollback = Status::OK();
                details.push_back({i,j,100+j,err,{},{}});
                out.clear();
                return err;
            }
            reg.keys.push_back(s.nextKey++);
            details.push_back({i,j,100+j,Status::OK(),RegisteredMemory{reg.region,handle,reg.keys.back()},{}});
        }
        out.push_back({reg.region,handle,reg.keys.front()});
        prepared.push_back(std::move(reg));
    }
    for (std::size_t i=0; i<out.size(); ++i) s.regions.emplace(out[i].handle,std::move(prepared[i]));
    s.controls->mappings += out.size()*s.config.sources.size();
    return Status::OK();
}
Status LabProvider::UnregisterRegions(Range<const RegisteredMemory> input, std::vector<RegistrationOutcome>& details)
{
    auto& s = *state_;
    std::scoped_lock lock(s.mutex, s.diskMutex);
    std::set<MRHandle> seen;
    details.clear();
    if (!input.data || !input.size) return Bad("empty unregistration");
    for (std::size_t i=0; i<input.size; ++i) {
        auto h = input.data[i].handle;
        if (!s.regions.count(h) || !seen.insert(h).second)
            return Status::Error(Code::BUFFER_NOT_REGISTERED,"unknown or duplicate registration");
    }
    for (std::size_t i=0; i<input.size; ++i) {
        const auto& item = input.data[i];
        for (std::size_t j=1; j<=s.config.sources.size(); ++j)
            details.push_back({i,j,100+j,Status::OK(),item,{}});
        s.regions.erase(item.handle);
    }
    s.controls->mappings -= input.size*s.config.sources.size();
    return Status::OK();
}
Status LabProvider::ResolveMemory(const SelectedPath& path, Range<const Buffer> input, Range<MrUse> out) const
{
    auto& s = *state_;
    std::scoped_lock lock(s.mutex, s.diskMutex);
    auto it = s.links.find(path.id.connId);
    if (it == s.links.end() || path.nic != it->second.path.nic ||
        path.protectionDomain != it->second.path.protectionDomain)
        return Status::Error(Code::CONNECTION_ERROR,"network identity changed");
    if (input.size != out.size || (input.size && (!input.data || !out.data))) return Bad("MR shape");
    for (std::size_t i=0; i<input.size; ++i) {
        auto mr = s.regions.find(input.data[i].handle);
        auto& region = input.data[i].region;
        if (mr == s.regions.end() || !Covers(mr->second.region,region) ||
            region.deviceId != mr->second.region.deviceId || region.memoryType != mr->second.region.memoryType)
            return Status::Error(Code::BUFFER_NOT_REGISTERED,"not mapped");
        out.data[i] = {input.data[i],mr->second.keys[path.nic-1]};
    }
    return Status::OK();
}
}  // namespace kv::v21
