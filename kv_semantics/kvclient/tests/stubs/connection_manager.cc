// Test-only CM. Publish one snapshot and expose one selectable path per Node.
#include "connection/connection_manager_impl.h"
#include "provider.h"

namespace kvclient {

ConnectionManager::ConnectionManager(TransportProvider& provider, Transport& transport)
    : impl_(new ConnectionManagerImpl{provider, transport, {}, {}, {}, {}, {}, {}, {}})
{
    for (NodeId node : {10, 11}) {
        auto connection = std::make_shared<Connection>();
        connection->spec.id = node == 10 ? 7 : 8;
        connection->spec.node = node;
        connection->qpHandlers.resize(3);
        connection->qpHandlers[2].id = 2;
        impl_->connGroups[node].connections.push_back(std::move(connection));
    }
}
ConnectionManager::~ConnectionManager() = default;

Status ConnectionManager::NotifyViewUpdate(SnapshotRef candidate)
{
    impl_->latest = std::move(candidate);
    return Status::OK();
}

Status ConnectionManager::GetSnapshot(std::uint64_t epoch, SnapshotRef& out) const
{
    const auto& s = impl_->latest;
    if (!s || (epoch != kv::kInvalidEpoch && epoch != s->globalEpoch)) {
        return Status::Error(StatusCode::NOT_FOUND, "snapshot missing in test");
    }
    out = s;
    return Status::OK();
}

bool ConnectionManager::SelectConnection(const PathRequest& request, ConnectionSelection& out)
{
    out = {};
    const auto group = impl_->connGroups.find(request.node);
    if (group == impl_->connGroups.end()) { return false; }
    const auto& connection = group->second.connections.front();
    auto& qp = connection->qpHandlers[2];
    qp.availableInflightIO = dynamic_cast<test::Provider&>(impl_->provider).qpCredit;
    if (!qp.availableInflightIO) { return false; }
    out.connection = connection;
    out.availableQps = {&qp};
    return true;
}

bool ConnectionManager::SelectQP(ConnectionSelection& selection, const PathRequest& request,
                                 std::size_t)
{
    const auto group = impl_->connGroups.find(request.node);
    if (group == impl_->connGroups.end()) { return false; }
    const auto& connection = group->second.connections.front();
    auto& qp = connection->qpHandlers[2];
    if (selection.connection != connection || selection.availableQps.size() != 1 ||
        selection.availableQps.front() != &qp) {
        return false;
    }
    qp.availableInflightIO = dynamic_cast<test::Provider&>(impl_->provider).qpCredit;
    if (!qp.availableInflightIO) { return false; }
    selection.id = {connection->spec.id, qp.id};
    selection.diskLimit = 16;
    selection.mtuBytes = 4096;
    selection.availableIo = qp.availableInflightIO;
    return true;
}

}  // namespace kvclient
