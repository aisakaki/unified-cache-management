// Experimental KVC scheduler. The submitted context is borrowed only through Accept.
#include "detail.h"
#include "kv21/names.h"

#include <algorithm>
#include <limits>

namespace kv::v21 {
namespace {
using Code = StatusCode;
Status Invalid(const char* what) { return Status::Error(Code::INVALID_ARGUMENT, what); }
Status Offline() { return Status::Error(Code::NOT_INITIALIZED, "scheduler offline"); }
Status Missing() { return Status::Error(Code::TASK_NOT_FOUND, "unknown or consumed task"); }
bool Contains(const MemoryRegion& outer, const MemoryRegion& inner)
{
    return inner.memoryType == outer.memoryType && inner.deviceId == outer.deviceId &&
           inner.addr >= outer.addr && inner.size && inner.size <= outer.size &&
           inner.addr - outer.addr <= outer.size - inner.size;
}
}

Scheduler::Scheduler(InstanceServices& s, const SnapshotSource& v, TransportIngress& t, Provider& p)
    : state_(new State(s, v, t, p)) {}
Scheduler::~Scheduler() { Shutdown(); }

Status Scheduler::Init(const KvClientConfig& cfg)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> guard(s.lifecycle);
    if (s.started) return Status::Error(Code::RESOURCE_BUSY, "already started");
    if (!cfg.maxInflightTasks || !cfg.defaultWaitTimeoutMs) return Invalid("invalid task limits");
    auto status = s.services.Start(cfg, *this);
    if (!status.ok()) return status;
    s.limit = cfg.maxInflightTasks;
    s.waitMs = cfg.defaultWaitTimeoutMs;
    s.started = true;
    {
        std::unique_lock<std::mutex> q(s.queueLock);
        try {
            s.looper = std::thread(&State::TaskLooper, &s);
            s.accepting = true;
        } catch (...) {
            s.accepting = false;
            q.unlock();
            s.services.Stop();
            s.started = false;
            return Status::Error(Code::INTERNAL_ERROR, "TaskLooper creation failed");
        }
    }
    return Status::OK();
}

Status Scheduler::Shutdown()
{
    auto& s = *state_;
    std::unique_lock<std::mutex> guard(s.lifecycle, std::try_to_lock);
    if (!guard) return Status::Error(Code::RESOURCE_BUSY, "lifecycle in progress");
    if (!s.started) return Status::OK();
    if (s.looper.get_id() == std::this_thread::get_id())
        return Status::Error(Code::RESOURCE_BUSY, "shutdown from prerequisite");
    {
        std::lock_guard<std::mutex> q(s.queueLock);
        s.accepting = false;
    }
    s.wake.notify_all();
    // Wait before joining: an admitted prerequisite may be blocked in user code.
    // Keep the workers, paths and response scanner alive while admitted tasks still need them.
    {
        std::unique_lock<std::mutex> registry(s.registryLock);
        if (!s.drained.wait_for(registry,std::chrono::seconds(5),[&]{ return s.active.empty(); }))
            return Status::Error(Code::RESOURCE_BUSY,"active tasks still draining");
    }
    if (s.looper.joinable()) s.looper.join();
    auto st = s.services.Stop();
    if (!st.ok()) return st;
    std::scoped_lock locked(s.registryLock, s.queueLock);
    if (!s.active.empty()) return Status::Error(Code::RESOURCE_BUSY, "active tasks after drain");
    s.claimable.clear();  // Closing an instance invalidates IDs not claimed before shutdown.
    s.regions.clear();
    s.sendTasks.clear();
    s.started = false;
    return Status::OK();
}

Status Scheduler::State::SelectSnapshot(IoContext& caller, SnapshotRef& selected) const
{
    auto status = snapshots.GetSnapshot(caller.epoch, selected);
    if (!status.ok()) return status;
    if (!selected || (caller.HasEpoch() && caller.epoch != selected->globalEpoch))
        return Status::Error(Code::NOT_FOUND, "epoch mismatch");
    caller.epoch = selected->globalEpoch;
    return Status::OK();
}

Status Scheduler::State::Resolve(const InputRequest& request, std::vector<ResolvedIo>& out)
{
    if (request.kvns.empty()) return Invalid("empty namespace");
    const auto ns = NamespaceId(request.kvns);
    return std::visit([&](const auto& input) -> Status {
        if (input.empty()) return Invalid("empty request");
        out.reserve(input.size());
        for (const auto& item : input) {
            const BinaryKey* key = nullptr;
            ResolvedIo io{};
            io.kvns = ns;
            if constexpr (std::is_same_v<std::decay_t<decltype(item)>, KVBuffer>) {
                key = item.key.TryGetBinaryKey();
                io.buffer = item.buffer;
                io.offset = item.offset;
                if (!io.buffer.region.addr || !io.buffer.region.size ||
                    io.buffer.region.size > 0xffffff) return Invalid("unencodable buffer");
            } else {
                key = item.TryGetBinaryKey();
            }
            if (!key) return Status::Error(Code::UNSUPPORTED, "raw 16-byte keys required");
            io.key = *key;
            out.push_back(io);
        }
        return Status::OK();
    }, request.input);
}

Status Scheduler::State::Accept(InputRequest&& request, IoContext& caller, TaskId& id)
{
    id = kInvalidTaskId;
    if (!accepting) return Offline();
    auto task = std::make_shared<Task>();
    auto record = std::make_shared<Record>();
    record->task = task;
    auto st = Resolve(request, task->io);
    if (!st.ok()) return st;
    task->result.entryStatus.resize(task->io.size(), {Code::IN_PROGRESS, {}});
    if (request.command == Command::Exist) {
        task->result.queryResult.emplace().exists.resize(task->io.size());
    }
    // No worker will ever write to the caller's IoContext. Publish only on successful admission.
    std::lock_guard<std::mutex> registry(registryLock);
    if (!accepting) return Offline();
    if (active.size() >= limit || claimable.size() >= limit)
        return Status::Error(Code::RESOURCE_BUSY, "task registry full");
    if (request.command == Command::Store || request.command == Command::Load) {
        for (const auto& io : task->io) {
            auto it = regions.find(io.buffer.handle);
            if (it == regions.end() || !Contains(it->second.region, io.buffer.region))
                return Status::Error(Code::BUFFER_NOT_REGISTERED, "range outside registration");
        }
    }
    st = SelectSnapshot(request.context, task->snapshot);
    if (!st.ok()) return st;
    task->request = std::move(request);
    std::lock_guard<std::mutex> q(queueLock);
    if (!accepting) return Offline();
    do { task->taskId = next++; }
    while (!task->taskId || active.count(task->taskId) || claimable.count(task->taskId));
    try {
        active.emplace(task->taskId, record);
        claimable.emplace(task->taskId, record);
        taskQueue.push_back(task);
    } catch (...) {
        active.erase(task->taskId);
        claimable.erase(task->taskId);
        return Status::Error(Code::INTERNAL_ERROR, "admission allocation failed");
    }
    id = task->taskId;
    caller.epoch = task->snapshot->globalEpoch;
    wake.notify_one();
    return Status::OK();
}

Status Scheduler::QueryAsync(std::string ns, const std::vector<CacheKey>& keys, TaskId& id,
                             IoContext& ctx, QueryMode mode)
{
    if (mode == QueryMode::REVERSED) {
        id = kInvalidTaskId;
        return Status::Error(Code::UNSUPPORTED, "reversed query");
    }
    return state_->Accept({std::move(ns), Command::Exist, {mode}, ctx, keys}, ctx, id);
}
Status Scheduler::LoadAsync(std::string ns, const std::vector<KVBuffer>& data, TaskId& id, IoContext& ctx)
{
    return state_->Accept({std::move(ns), Command::Load, {}, ctx, data}, ctx, id);
}
Status Scheduler::StoreAsync(std::string ns, const std::vector<KVBuffer>& data, TaskId& id, IoContext& ctx)
{
    return state_->Accept({std::move(ns), Command::Store, {}, ctx, data}, ctx, id);
}
Status Scheduler::DeleteAsync(std::string ns, const std::vector<CacheKey>& keys, TaskId& id, IoContext& ctx)
{
    return state_->Accept({std::move(ns), Command::Delete, {}, ctx, keys}, ctx, id);
}
Status Scheduler::LoadAsyncWithConsistence(std::string, const std::vector<KVBuffer>&, TaskId& id, IoContext&)
{
    id = kInvalidTaskId;
    return Status::Error(Code::UNSUPPORTED, "reserved entry");
}

Status Scheduler::State::Split(Task& task)
{
    std::vector<ResolvedKey> keys;
    keys.reserve(task.io.size());
    for (const auto& io : task.io) keys.push_back(io.key);
    std::vector<NodeId> targets;
    auto st = task.snapshot->RouteKeys(task.io.front().kvns, {keys.data(),keys.size()}, targets);
    if (!st.ok()) return st;
    if (targets.size() != keys.size()) return Status::Error(Code::INTERNAL_ERROR, "route shape");
    std::unordered_map<NodeId, SubTask*> byNode;
    for (std::size_t i = 0; i < targets.size(); ++i) {
        auto& sub = byNode[targets[i]];
        if (!sub) {
            task.subTasks.emplace_back(std::make_unique<SubTask>());
            sub = task.subTasks.back().get();
            sub->nodeId = targets[i];
        }
        sub->originalIndices.push_back(i);
    }
    task.remaining = task.subTasks.size();
    return Status::OK();
}

Status Scheduler::State::Dispatch(const TaskRef& task)
{
    std::vector<EnqueueOutcome> accepted;
    try {
        accepted.resize(task->subTasks.size());
        for (std::size_t i = 0; i < accepted.size(); ++i) accepted[i].index = i;
        {
            std::lock_guard<std::mutex> registry(registryLock);
            active.at(task->taskId)->counted.resize(accepted.size());
        }
        std::lock_guard<std::mutex> q(queueLock);
        sendTasks.push_back(task);
    } catch (...) {
        Fail(task,{Code::INTERNAL_ERROR,{}});
        return {Code::INTERNAL_ERROR,{}};
    }
    Status status;
    try {
        status = transport.AddSubTasks(task, {accepted.data(), accepted.size()});
    } catch (...) {
        // Only explicit successful outcomes are owned by the consumer.
        status = {Code::INTERNAL_ERROR,{}};
    }
    for (std::size_t i = 0; i < accepted.size(); ++i) {
        if (accepted[i].status.ok()) continue;
        auto& sub = *task->subTasks[i];
        auto reason = accepted[i].status.code;
        if (reason == Code::IN_PROGRESS) reason = status.ok() ? Code::INTERNAL_ERROR : status.code;
        {
            std::lock_guard<std::mutex> lock(sub.progressLock);
            for (auto index : sub.originalIndices) task->result.entryStatus[index] = {reason,{}};
            sub.registrationClosed = sub.completionNotified = true;
        }
        Complete({task,i});
    }
    task->dispatchClosed.store(true);
    Retire(task);
    if (task->remaining.load() == 0) FinalizeTask(task);
    return status;
}

void Scheduler::State::TaskLooper()
{
    for (;;) {
        TaskRef task;
        {
            std::unique_lock<std::mutex> lock(queueLock);
            wake.wait(lock,[&]{ return !accepting || !taskQueue.empty(); });
            if (taskQueue.empty()) return;
            task = std::move(taskQueue.front());
            taskQueue.pop_front();
        }
        try {
            auto callback = std::move(task->request.context.prerequisite);
            if (callback) {
                auto st = callback();
                if (!st.ok()) { Fail(task, st); continue; }
            }
            auto status = Split(*task);
            if (!status.ok()) { Fail(task, status); continue; }
        } catch (...) {
            Fail(task, Status::Error(Code::INTERNAL_ERROR, "prerequisite or routing exception"));
            continue;
        }
        // Once handoff starts, only the explicitly unaccepted entries belong to us.
        Dispatch(task);
    }
}

void Scheduler::State::Fail(const TaskRef& task, Status status)
{
    std::fill(task->result.entryStatus.begin(), task->result.entryStatus.end(), status);
    task->result.status = status;
    task->remaining = 0;
    task->dispatchClosed = true;
    FinalizeTask(task);
}

TaskRef Scheduler::FrontSendTask() const
{
    std::lock_guard<std::mutex> q(state_->queueLock);
    return state_->sendTasks.empty() ? nullptr : state_->sendTasks.front();
}
bool Scheduler::State::Retire(const TaskRef& task)
{
    if (!task || !task->dispatchClosed) return false;
    for (const auto& sub : task->subTasks) {
        std::lock_guard<std::mutex> progress(sub->progressLock);
        if (!sub->registrationClosed) return false;
    }
    std::lock_guard<std::mutex> q(queueLock);
    if (sendTasks.empty() || sendTasks.front() != task) return false;
    sendTasks.pop_front();
    return true;
}
bool Scheduler::TryRetireHead(const TaskRef& task) { return state_->Retire(task); }
Status Scheduler::DisconnectTimedOut(const BatchRef& batch)
{
    return state_->services.DisconnectTimedOut(batch);
}
void Scheduler::CompleteSubTask(SubTaskRef ref) { state_->Complete(std::move(ref)); }

void Scheduler::State::Complete(SubTaskRef ref)
{
    auto& task = ref.owner;
    if (!task) return;
    {
        std::lock_guard<std::mutex> registry(registryLock);
        auto it = active.find(task->taskId);
        if (it == active.end() || it->second->task != task) return;
        auto& seen = it->second->counted;
        if (ref.index >= seen.size() || seen[ref.index]) return;
        seen[ref.index] = true;
    }
    if (task->remaining.fetch_sub(1) == 1 && task->dispatchClosed.load()) FinalizeTask(task);
}

void Scheduler::State::FinalizeTask(const TaskRef& task)
{
    std::shared_ptr<Record> record;
    {
        std::lock_guard<std::mutex> registry(registryLock);
        auto it = active.find(task->taskId);
        if (it == active.end()) return;
        record = it->second;
        active.erase(it);
        if (active.empty()) drained.notify_all();
    }
    {
        std::lock_guard<std::mutex> guard(record->mutex);
        auto& result = task->result;
        if (result.status.ok()) {
            auto n = std::count_if(result.entryStatus.begin(), result.entryStatus.end(),
                                   [](const Status& s) { return !s.ok(); });
            if (n > 0) {
                if (static_cast<std::size_t>(n) == result.entryStatus.size()) {
                    result.status = {result.entryStatus.front().code,{}};
                } else result.status = {Code::PARTIAL_FAILED,{}};
            }
            for (const auto& sub : task->subTasks)
                if (sub->timedOut) result.status = {Code::TIMEOUT,{}};
            if (result.queryResult) {
                auto& qr = *result.queryResult;
                qr.matchedKeyCount = 0;
                for (std::size_t i = 0; i < qr.exists.size(); ++i) {
                    if (!result.entryStatus[i].ok() || !qr.exists[i]) break;
                    ++qr.matchedKeyCount;  // develop EXACT currently shares PREFIX semantics.
                }
            }
        }
        record->finalized = true;
    }
    record->ready.notify_all();
}

bool Scheduler::Check(TaskId id)
{
    std::shared_ptr<State::Record> rec;
    {
        std::lock_guard<std::mutex> lock(state_->registryLock);
        auto it = state_->claimable.find(id);
        if (it == state_->claimable.end()) return true;
        rec = it->second;
    }
    std::lock_guard<std::mutex> guard(rec->mutex);
    return rec->finalized;
}

Status Scheduler::Wait(TaskId id, std::uint64_t ms, TaskResult& out)
{
    std::shared_ptr<State::Record> rec;
    {
        std::lock_guard<std::mutex> lock(state_->registryLock);
        auto it = state_->claimable.find(id);
        if (it == state_->claimable.end() || it->second->claimed) { out = {}; return out.status = Missing(); }
        rec = it->second;
        rec->claimed = true;
    }
    std::unique_lock<std::mutex> lock(rec->mutex);
    if (!ms) ms = state_->waitMs;
    ms = std::min<std::uint64_t>(ms, 86400000ULL * 365 * 10);
    const auto done = rec->ready.wait_for(lock, std::chrono::milliseconds(ms), [&]{ return rec->finalized; });
    lock.unlock();
    {
        std::lock_guard<std::mutex> registry(state_->registryLock);
        auto it = state_->claimable.find(id);
        if (it != state_->claimable.end() && it->second == rec) state_->claimable.erase(it);
    }
    if (!done) {
        out = {};
        return out.status = Status::Error(Code::TIMEOUT, "wait expired, IO may still be active");
    }
    out = std::move(rec->task->result);
    return out.status;
}

Status Scheduler::GetFinished(const std::vector<TaskId>& ids, std::vector<TaskResult>& out)
{
    out.clear();
    for (auto id : ids) {
        TaskResult item;
        if (Check(id)) Wait(id, 1, item);
        else item.status = Status::Error(Code::IN_PROGRESS, "not complete");
        out.emplace_back(std::move(item));
    }
    return Status::OK();
}

Status Scheduler::RegisterRegions(const std::vector<MemoryRegion>& input, std::vector<RegisteredMemory>& out)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.registryLock);
    if (!s.accepting) return Offline();
    out.clear();
    std::vector<RegistrationOutcome> details;
    auto status = s.provider.RegisterRegions({input.data(), input.size()}, out, details);
    for (const auto& reg : out) s.regions.emplace(reg.handle, reg);
    return status;
}
Status Scheduler::UnregisterRegions(const std::vector<RegisteredMemory>& input)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.registryLock);
    if (!s.accepting) return Offline();
    for (const auto& item : input) {
        for (const auto& entry : s.active)
            for (const auto& io : entry.second->task->io)
                if (io.buffer.handle == item.handle)
                    return Status::Error(Code::RESOURCE_BUSY, "MR still referenced");
    }
    std::vector<RegistrationOutcome> details;
    auto status = s.provider.UnregisterRegions({input.data(), input.size()}, details);
    if (status.ok()) for (const auto& item : input) s.regions.erase(item.handle);
    return status;
}
}  // namespace kv::v21
