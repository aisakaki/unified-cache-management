#include "instance.h"
#include "kvclient/wire.h"
#include "connection/connection_manager_impl.h"
#include "scheduler/scheduler_impl.h"
#include "stubs/provider.h"
#include "transport/send_pipeline_impl.h"
#include "transport/completion_looper.h"
#include "transport/worker_impl.h"

#include <limits>

namespace {
using namespace kvclient;
using namespace std::chrono_literals;

// Exercise the combined initialization call through the public provider interface.
// The host shell has no backend and must report that initialization is unsupported.
bool CheckProviderInit()
{
    test::Provider shell;
    TransportProvider& provider = shell;
    const BufferLayout layout{};
    return provider.Init({}, {}, layout).code == StatusCode::UNSUPPORTED;
}

// A visit keeps its original handlers and sees live credits across a Node wait.
bool CheckSelection()
{
    constexpr auto lastId = std::numeric_limits<QpId>::max();
    auto connection = std::make_shared<Connection>();
    connection->qpHandlers.resize(lastId + 1);
    auto& first = connection->qpHandlers.front();
    auto& last = connection->qpHandlers.back();
    first.availableInflightIO = 1;
    last.id = lastId;
    last.availableInflightIO = 1;
    std::weak_ptr<Connection> original = connection;
    ConnectionGroup group{10, Target::M800, {connection}};
    const PathRequest request{10, Command::Load, std::nullopt};
    SendPipeline::Selection waiting;
    if (!group.SelectConnection(request, waiting)) { return false; }

    // A later visit sees only the first QP. The earlier one still holds both.
    last.channelState = ChannelState::Draining;
    {
        SendPipeline::Selection later;
        if (!group.SelectConnection(request, later)) { return false; }
        first.availableInflightIO = 0;
        last.availableInflightIO = 0;
        if (connection->SelectQP(waiting, request, 16)) { return false; }
        last.availableInflightIO = 3;
        if (connection->SelectQP(later, request, 16)) { return false; }
    }
    group.connections.clear();
    connection.reset();
    if (auto live = original.lock(); !live || !live->SelectQP(waiting, request, 16)) {
        return false;
    }
    waiting = {};
    return original.expired();
}

// Reject malformed and out-of-range instance attributes before using a slot.
bool CheckGroupCapacity()
{
    kv::KvClientConfig config{};
    IoLimits limits{};
    limits.sgesPerGroup = 32;
    if (ReadSgeGroupCapacity(config, limits).code != StatusCode::OK ||
        limits.sgesPerGroup != kSlotsPerGroup) { return false; }
    auto& attr = config.attrs["sge.group.capacity"];
    for (auto n : {32u, 33u, 1023u, 1024u}) {
        attr = std::to_string(n);
        if (ReadSgeGroupCapacity(config, limits).code != StatusCode::OK ||
            limits.sgesPerGroup != n || limits.batchIo != 16 ||
            SendPipelineImpl::IsLastSlot(static_cast<SlotId>(n - 2), limits) ||
            !SendPipelineImpl::IsLastSlot(static_cast<SlotId>(n - 1), limits)) { return false; }
    }
    limits.sgesPerGroup = 33;
    for (auto value : {"", "-1", "0", "31", "1025", "32x", "1.5", "18446744073709551616"}) {
        attr = value;
        if (ReadSgeGroupCapacity(config, limits).code != StatusCode::INVALID_ARGUMENT ||
            limits.sgesPerGroup != 33) { return false; }
    }
    return true;
}

// A retry can block again once rescans drain or occupancy falls to half the average.
bool CheckNodeAdmission()
{
    const auto block = WorkerImpl::ShouldBlockForNode;
    return block(false, 5, 32, 4) && block(true, 3, 32, 4) && block(true, 4, 32, 4) &&
           !block(true, 5, 32, 4) && block(true, 4, 33, 4) && !block(true, 5, 33, 4) &&
           block(true, 0, 1, 4) && !block(true, 1, 1, 4) && block(true, 5, -1, 4);
}

// Adding another failed Node must preserve the original timeout boundary.
bool CheckErrorTask()
{
    const TimePoint start{};
    WorkerImpl::ErrorTask error{start, {10}};
    const auto timeout = IoLimits{}.ioSendTimeout;
    error.errorNodes.insert(12);
    error.errorNodes.erase(10);
    return !error.IsTimeout(start + timeout, timeout) && error.IsTimeout(start + timeout + 1ms, timeout);
}

// A Wait timeout consumes the ID. The record still owns the child's progress after dequeue.
bool CheckSubTaskLifetime()
{
    decltype(SchedulerImpl::records) records;
    auto record = std::make_shared<SchedulerImpl::Record>();
    record->taskId = 41;
    record->command = Command::Load;
    record->snapshot = std::make_shared<Snapshot>();
    record->subTasks.push_back(SubTask{10, {3, 1}, std::nullopt});
    record->remaining.store(1);
    records.emplace(record->taskId, record);
    std::weak_ptr<SchedulerImpl::Record> parent = record;
    std::weak_ptr<Snapshot> snapshot = record->snapshot;

    NodeQueue node{};
    node.node = 10;
    node.subTaskQueue.push_back({record, 0});
    record->consumed = true;
    record.reset();
    {
        const auto& ref = node.subTaskQueue.front();
        std::lock_guard<std::mutex> lock(ref.owner->progressLock);
        auto& child = ref.owner->subTasks.at(ref.index);
        child.cursor = 2;
        child.batchSlices.push_back({std::make_shared<SubBatchContext>(), 0, 0, 2});
    }
    node.subTaskQueue.pop_front();
    if (parent.expired() || snapshot.expired()) { return false; }
    {
        auto& live = *records.at(41);
        if (parent.lock().get() != &live || !live.consumed || live.remaining.load() != 1 ||
            live.command != Command::Load || live.taskId != 41) {
            return false;
        }
        auto& child = live.subTasks.at(0);
        if (child.cursor != 2 || child.batchSlices.size() != 1 ||
            child.originalIndices.at(0) != 3 || child.completionReported) {
            return false;
        }
        child.batchSlices.clear();
        child.completionReported = true;
        live.remaining.store(0);
        live.finalized = true;
    }
    records.erase(41);
    return parent.expired() && snapshot.expired();
}

// A second slice keeps the command results alive after the first one is released.
bool CheckBatchSlices()
{
    // One command holds the tail of one SubTask and the head of another.
    auto batch = std::make_shared<SubBatchContext>();
    batch->results.resize(16);
    batch->results[1].code = StatusCode::OK;
    std::weak_ptr<SubBatchContext> observed = batch;
    BatchSlice a{batch, 0, 16, 1};
    BatchSlice b{batch, 1, 0, 15};
    if (a.batch->completed.load() || a.batchStart + a.count != b.batchStart) { return false; }
    batch->completed.store(true);
    batch.reset();
    a.batch.reset();
    if (observed.expired() || !b.batch->completed.load() ||
        b.batch->results[b.batchStart].code != StatusCode::OK) {
        return false;
    }
    b.batch.reset();
    return observed.expired();
}
}  // namespace

// Exercise shared types and failure paths without linking a transport implementation.
int main()
{
    BinaryKey a16{};
    BinaryKey b16{};
    a16[15] = std::byte{0x31};
    b16[15] = std::byte{0x32};
    const auto first = CacheKey::FromBytes(a16);
    const auto second = CacheKey::FromBytes(b16);
    if (first == second || !first.TryGetBinaryKey() || *first.TryGetBinaryKey() != a16) { return 1; }
    if (!CheckGroupCapacity()) { return 13; }
    if (!CheckProviderInit()) { return 15; }
    if (!CheckNodeAdmission()) { return 14; }
    if (!CheckSelection()) { return 10; }
    if (!CheckErrorTask()) { return 3; }
    if (!CheckBatchSlices()) { return 4; }
    if (!CheckSubTaskLifetime()) { return 12; }

    const IoLimits limits{};
    if (limits.maxInflightNode != 32 || limits.ioSendTimeout != 1000ms || limits.responseCores != 1 ||
        limits.sendCores != 1 || limits.workersPerCore != 2 || limits.maxInflightWqe != 8192 ||
        limits.batchIo != 16) {
        return 5;
    }
    return 0;
}
