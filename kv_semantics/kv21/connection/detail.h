// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/connection.h"
#include <deque>
#include <list>

namespace kv::v21 {

struct QPHandler {
    QpId id;
    bool isAdminQP;
    ChannelState channelState;
    std::size_t availableInflightIO;
    std::size_t unsignalWQENum;
    TimePoint lastIoTime;
};
class PathLifetime {
public:
    ConnectionSpec spec;
    ConnectionState state;
    NegotiatedPath negotiation;
    std::vector<QPHandler> qpHandlers;
    bool NeedReconnect() const;
};
struct ConnectionGroup {
    NodeId nodeId;
    Target nodeType;
    std::vector<std::shared_ptr<PathLifetime>> connections;
};
struct ConnectionManager::State {
    Provider& provider;
    TransportIngress& transport;
    ConnectionOptions config;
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
    std::list<SnapshotRef> snapshots;
    std::unordered_map<NodeId, ConnectionGroup> connGroups;
    std::deque<ConnectionTask> connectionQueue;
    std::deque<ConnectionTask> reconnectionQueue;
    void CheckPublication(PublishRound&, TimePoint);
    void RunConnectionTask(ConnectionTask);
    void KeepAliveLooper();
    void QPErrorWatcher();
    void RecoveryLooper();
};

}  // namespace kv::v21
