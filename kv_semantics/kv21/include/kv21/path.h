// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/base.h"

namespace kv::v21 {

struct PathId {
    ConnectionId connId;
    QpId qpId;
};
struct ConnectionSpec {
    ConnectionId id;
    NodeId node;
    Target target;
    SourceEndpoint source;
    NodeEndpoint destination;
};
struct QpSpec {
    QpId id;
    bool admin;
    std::size_t capacityIo;
};
struct NegotiatedPath {
    std::vector<QpSpec> qps;
    std::size_t mtuBytes;
    std::unordered_map<Command, std::size_t> maxIo;
    std::uint64_t nic;
    std::uint64_t protectionDomain;
};
enum class ChannelState { Active, Draining, Failed };
enum class ConnectionState { Connecting, Active, Standby, Failed, Deleting };
struct QpState {
    ConnectionState connection;
    ChannelState channel;
    std::size_t availableIo;
    std::size_t inflightIo;
    TimePoint lastSendTime;
};
struct Probe {
    NodeId node;
    PathId target;
};
class PathLifetime;  // CM-owned identity. An old command may outlive view removal.
struct ConnectionChoice {
    std::shared_ptr<const PathLifetime> pin;
    ConnectionId id;
    Command command;  // Negotiated limits are per operation.
    bool useAdmin;
};
struct SelectedPath {
    ConnectionChoice connection;
    PathId id;
    std::size_t diskLimit;
    std::size_t mtuBytes;
    std::size_t availableIo;
    std::uint64_t nic;
    std::uint64_t protectionDomain;
};
enum class Availability { Unknown, Ready, NoPath, NoCredit, StaleProbe };
struct PathRequest {
    NodeId node;
    Command command;
    std::optional<Probe> probe;
};
struct QpDebit {
    QpDebit() = default;
    QpDebit(const QpDebit&) = delete;
    QpDebit& operator=(const QpDebit&) = delete;
    QpDebit(QpDebit&&) noexcept = default;
    QpDebit& operator=(QpDebit&&) = delete;
    // A valid pin is required to release. Moving the pin invalidates the source.
    PathId path{};
    std::size_t ioNum{};
    bool signaled{};
    std::shared_ptr<const PathLifetime> pin;
};
class PathControl {
public:
    virtual ~PathControl() = default;
    virtual Status GetNodeId(ConnectionId, NodeId&) const = 0;
    virtual Availability HasAvailableConnection(const PathRequest&) const = 0;
    virtual Status GetQPState(PathId, QpState&) const = 0;
    virtual Status UpdateQPState(PathId, ChannelState) = 0;
    virtual void RecordSend(PathId, TimePoint) noexcept = 0;
    virtual Availability SelectConnection(const PathRequest&, ConnectionChoice&) = 0;
    virtual Availability SelectQP(const ConnectionChoice&, std::size_t batchIo, SelectedPath&) = 0;
    virtual Availability SelectAdminQP(const ConnectionChoice&, SelectedPath&) = 0;
    virtual Availability CheckProbe(const Probe&, TimePoint, SelectedPath&) = 0;
    // Linearization point. Recheck original IDs, active state, probe eligibility and credits.
    // Debit real IOs; signaled counts successful commands per QP, not IOs.
    virtual Availability ConsumeQPInflight(const PathRequest&, const SelectedPath&,
                                          std::size_t realIoNum, TimePoint, QpDebit&) = 0;
    virtual void ReleaseQPInflight(QpDebit original) noexcept = 0;
};

}  // namespace kv::v21
