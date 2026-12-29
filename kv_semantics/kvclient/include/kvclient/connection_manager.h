// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// ConnectionManager reconciles connections with each view and publishes snapshots to Scheduler.
// It selects paths for SendPipeline, accounts for QP credits and recovers failed connections.

#include "kvclient/base.h"
#include "kvclient/view.h"
#include <memory>
#include <optional>
#include <unordered_map>
#include <vector>

namespace kvclient {

class TransportProvider;
class Transport;
struct Connection;
struct QPHandler;

// Identify the original QP for both normal responses and local error responses.
struct PathId {
    ConnectionId connId;
    QpId qpId;
};
// CM assigns the connection ID and supplies both endpoints to the provider.
struct ConnectionSpec {
    ConnectionId id;
    NodeId node;
    Target target;
    SourceEndpoint source;
    NodeEndpoint destination;
};
// Describe one QP in the connection returned by the provider. Capacity is in IOs.
struct QpSpec {
    QpId id;
    bool admin;
    std::size_t capacityIo;
};
// Use the negotiated MTU and per-command disk limits when computing batch size.
struct NegotiatedPath {
    std::vector<QpSpec> qps;
    std::size_t mtuBytes;
    std::unordered_map<Command, std::size_t> maxIo;
};
enum class ChannelState { Active, Draining, Failed };
// One visit owns the selection from connection choice through submission. Worker can
// pass it back to SendPipeline, but only CM and SendPipeline can access the path.
class ConnectionSelection final {
public:
    ConnectionSelection() = default;
    ConnectionSelection(ConnectionSelection&&) noexcept = default;
    ConnectionSelection& operator=(ConnectionSelection&&) noexcept = default;

private:
    friend class ConnectionManager;
    friend struct ConnectionGroup;
    friend struct Connection;
    friend class SendPipeline;
    // SelectConnection pins the original handlers across Node waits and rescans.
    std::shared_ptr<const Connection> connection;
    std::vector<const QPHandler*> availableQps;
    // SelectQP reads live credit from those handlers and fills the batch limits.
    PathId id{};
    std::size_t diskLimit{};
    std::size_t mtuBytes{};
    std::size_t availableIo{};
};
// A business command names a Node. A directed KeepAlive also identifies its original path.
struct PathRequest {
    NodeId node;
    Command command;
    std::optional<PathId> keepAliveTarget;
};

struct ConnectionManagerImpl;

class ConnectionManager final : public ViewListener {
public:
    // Borrow the provider for connection operations and Transport for directed KeepAlive.
    ConnectionManager(TransportProvider&, Transport&);
    // Release the CM instance after its loops and consumers stop using its paths.
    ~ConnectionManager() override;
    // Apply connection options and start connection processing, monitoring and recovery.
    Status Start(const ConnectionOptions&);
    // Stop CM background work and close managed connections after outstanding users finish.
    Status Stop();
    // Compare the candidate with the current snapshot. Connect new endpoints and retire removed
    // paths. Start the publication window at the first connection submission.
    Status NotifyViewUpdate(SnapshotRef) override;
    // Return the latest published snapshot for kv::kInvalidEpoch, or fail if the requested
    // epoch is missing. Existing Tasks keep their own snapshot references.
    Status GetSnapshot(std::uint64_t epoch, SnapshotRef&) const;
    // Map the connection recorded in WriteRsp to its Node for WQE accounting.
    Status GetNodeId(ConnectionId, NodeId&) const;
    // Check a Node for a rescan without selecting a path or consuming credits.
    bool HasAvailableConnection(const PathRequest&) const;
    // Select before Node admission. Return the chosen connection and the QPs eligible at that
    // instant. A directed probe stays on its original connection.
    bool SelectConnection(const PathRequest&, ConnectionSelection&);
    // Choose by live credit without rechecking the captured handlers' state. Store the path
    // and limits in the same selection without charging. On M900 with AdminQP, use it for Exist,
    // Delete, GetCustomInfo and KeepAlive. Otherwise probes use their target QP.
    bool SelectQP(ConnectionSelection&, const PathRequest&, std::size_t batchIo);
    // Charge real IOs on the captured QP even if it has entered Draining. Set signaled
    // on every 128th charged command on this QP.
    Status ConsumeQPInflight(PathId, std::size_t ioNum, bool& signaled);
    // Apply a single settlement to the original QP using the IO count stored with the command.
    Status ReleaseQPInflight(PathId, std::size_t ioNum);
    // Report the state of the specified QP on its owning connection.
    Status GetQPState(PathId, ChannelState&) const;
    // Exclude a draining QP from new selections while existing commands settle.
    Status UpdateQPState(PathId, ChannelState);

private:
    std::unique_ptr<ConnectionManagerImpl> impl_;
};

}  // namespace kvclient
