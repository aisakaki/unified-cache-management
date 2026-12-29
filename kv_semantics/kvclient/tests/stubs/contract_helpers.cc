// Test-only definitions for the boundary cases in contract_test.cc.
// Remove each definition when the test links its owning module.
#include "instance.h"
#include "kvclient/wire.h"
#include "connection/connection_manager_impl.h"
#include "transport/send_pipeline_impl.h"
#include "transport/worker_impl.h"
#include <charconv>

namespace kvclient {

Status ReadSgeGroupCapacity(const kv::KvClientConfig& config, IoLimits& limits)
{
    auto it = config.attrs.find("sge.group.capacity");
    std::size_t capacity = IoLimits{}.sgesPerGroup;
    if (it != config.attrs.end()) {
        const auto& value = it->second;
        const auto* end = value.data() + value.size();
        const auto parsed = std::from_chars(value.data(), end, capacity);
        if (parsed.ec != std::errc{} || parsed.ptr != end || capacity < 32 || capacity > kSlotsPerGroup) {
            return Status::Error(StatusCode::INVALID_ARGUMENT, "sge.group.capacity must be in [32, 1024]");
        }
    }
    limits.sgesPerGroup = capacity;
    return Status::OK();
}

bool SendPipelineImpl::IsLastSlot(SlotId slot, const IoLimits& limits) noexcept
{
    return static_cast<std::size_t>(slot) + 1 == limits.sgesPerGroup;
}

bool WorkerImpl::ShouldBlockForNode(bool hasRescans, std::size_t occupiedNodes,
                                    std::int32_t nodeLimit, std::size_t workerCount) noexcept
{
    if (!hasRescans || nodeLimit < 0 || workerCount == 0) { return true; }
    return occupiedNodes <= static_cast<std::size_t>(nodeLimit) / workerCount / 2;
}

bool WorkerImpl::ErrorTask::IsTimeout(TimePoint now, std::chrono::milliseconds timeout) const
{
    return now - timestamp > timeout;
}

// Single-connection fixture. Capture membership once, then read the original QPs' live credit.
bool ConnectionGroup::SelectConnection(const PathRequest& request, ConnectionSelection& out) const
{
    out = {};
    if (request.node != nodeId || connections.empty()) { return false; }
    out.connection = connections.front();
    for (const auto& qp : out.connection->qpHandlers) {
        if (qp.channelState == ChannelState::Active && qp.availableInflightIO) {
            out.availableQps.push_back(&qp);
        }
    }
    return !out.availableQps.empty();
}

bool Connection::SelectQP(ConnectionSelection& visit, const PathRequest&, std::size_t) const
{
    if (visit.connection.get() != this) { return false; }
    for (const auto* qp : visit.availableQps) {
        if (qp->availableInflightIO) {
            visit.id = {spec.id, qp->id};
            visit.availableIo = qp->availableInflightIO;
            return true;
        }
    }
    return false;
}

}  // namespace kvclient
