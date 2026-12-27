// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/connection.h"
#include <bitset>
#include <condition_variable>
#include <deque>
#include <list>
#include <thread>

namespace kv::v21 {

struct QPHandler {
    QpId id;
    bool isAdminQP;
    ChannelState channelState;
    std::size_t capacity;
    std::size_t availableInflightIO;
    std::size_t unsignalWQENum;
    TimePoint lastSendTime;
};

class PathLifetime {
public:
    ConnectionSpec spec;
    ConnectionState state{ConnectionState::Connecting};
    NegotiatedPath negotiation{};
    std::vector<QPHandler> qpHandlers;
    std::size_t nextDataQP{};
    bool connected{};
    // Provider events can arrive before CreateConnection returns its QP list.
    std::bitset<256> earlyFailures;
    bool NeedReconnect() const;
    bool Drained() const;
    bool UseAdmin(Command) const;
    bool IsActive() const;
    void Retire();
};

struct ConnectionGroup {
    NodeId nodeId;
    Target nodeType;
    std::vector<std::shared_ptr<PathLifetime>> connections;
};

struct ConnectionManager::State {
    State(Provider& d, TransportIngress& t) : provider(d), transport(t) {}
    Provider& provider;
    TransportIngress& transport;
    ConnectionOptions config{};
    struct Plan {
        ConnectionGroup group;
        std::vector<ConnectionSpec> additions;
    };
    struct PublishRound {
        SnapshotRef candidate;
        std::optional<TimePoint> firstSubmission;
        std::vector<NodeId> affected;
        bool published{};
    };
    struct ConnectionTask {
        NodeId nodeId;
        std::shared_ptr<PathLifetime> target;
        std::size_t backoffStep;
        TimePoint due;
    };

    // Reference implementation: one lock linearizes selection, debit, retirement
    // and publication. Never hold it across a Provider or Transport call.
    std::mutex mutex;
    std::mutex lifecycle;
    std::mutex publications;
    std::condition_variable wake;
    bool running{};
    bool probesEnabled{};
    std::optional<PublishRound> pending;
    std::thread publisher;
    std::thread recovery;
    std::thread watcher;
    std::thread keepAlive;
    std::vector<std::thread> builders;
    std::list<SnapshotRef> snapshots;
    SnapshotRef latest;
    std::unordered_map<NodeId, ConnectionGroup> connGroups;
    std::unordered_map<ConnectionId, std::shared_ptr<PathLifetime>> paths;
    std::uint32_t nextId{1};  // Never recycle an ID while an old event could still arrive.
    std::deque<ConnectionTask> connectionQueue;
    std::deque<ConnectionTask> reconnectionQueue;

    Status PlanUpdate(const SnapshotRef&, SnapshotDiff&, std::vector<Plan>&) const;
    Availability ChooseConnection(const PathRequest&, ConnectionChoice*) const;
    void CheckPublication(PublishRound&, TimePoint);
    void PublicationLoop();
    std::shared_ptr<PathLifetime> AddConnection(ConnectionSpec);
    void RunConnectionTask(ConnectionTask);
    void BuilderLoop();
    void KeepAliveLooper();
    void QPErrorWatcher();
    void RecoveryLooper();
    void Join();
    QPHandler* Find(PathId);
    bool ProbeEligible(PathLifetime&, QPHandler&, TimePoint) const;
    Status ChangeState(PathId, ChannelState);
    Availability Describe(const ConnectionChoice&, const QPHandler&, SelectedPath&) const;
};

}  // namespace kv::v21
