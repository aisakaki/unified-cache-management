// Test-only Transport. Refuse admission. Track one Node to detect an extra release.
#include "kvclient/transport.h"
#include <cstdlib>

namespace kvclient {

struct TransportImpl {
    NodeId node{};
    std::optional<GroupId> unsealed;
    std::size_t wqes{};
};

Transport::Transport() : impl_(std::make_unique<TransportImpl>()) {}
Transport::~Transport() = default;
Status Transport::NotifyViewUpdate(SnapshotRef) { return {StatusCode::UNSUPPORTED, {}}; }

Status Transport::AddSubTasks(const TaskRef& task)
{
    if (!task || task->subTasks.empty()) { return {StatusCode::INVALID_ARGUMENT, {}}; }
    return Status::Error(StatusCode::RESOURCE_BUSY, "injected admission failure");
}

Status Transport::AddNodeWQE(NodeId node, GroupId group, std::size_t count) noexcept
{
    if (impl_->wqes && impl_->node != node) { return {StatusCode::UNSUPPORTED, {}}; }
    impl_->node = node;
    impl_->unsealed = group;
    impl_->wqes += count;
    return Status::OK();
}

void Transport::GroupSealed(WorkerId, GroupId id) noexcept
{
    if (impl_->unsealed != id) { std::abort(); }
    impl_->unsealed.reset();
}

Status Transport::ReduceNodeWQE(NodeId node, std::size_t count) noexcept
{
    if (node != impl_->node || count > impl_->wqes) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "unexpected test debit");
    }
    impl_->wqes -= count;
    return Status::OK();
}

}  // namespace kvclient
