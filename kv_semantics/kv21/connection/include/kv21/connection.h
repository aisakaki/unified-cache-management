// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/provider.h"
#include "kv21/tasks.h"

namespace kv::v21 {

class ConnectionManager final : public PathControl, public SnapshotSource, public ViewListener {
public:
    ConnectionManager(Provider&, TransportIngress&);
    ~ConnectionManager() override;
    Status Start(const ConnectionOptions&);
    Status StopProbes();
    Status Stop();
    // Lab composition preflight only. No IDs are reserved; Notify rechecks on commit.
    Status ValidateViewUpdate(SnapshotRef) const;
    Status NotifyViewUpdate(SnapshotRef) override;
    Status GetSnapshot(std::uint64_t epoch, SnapshotRef&) const override;
    Status GetNodeId(ConnectionId, NodeId&) const override;
    Availability HasAvailableConnection(const PathRequest&) const override;
    Availability SelectConnection(const PathRequest&, ConnectionChoice&) override;
    Availability SelectQP(const ConnectionChoice&, std::size_t batchIo, SelectedPath&) override;
    Availability SelectAdminQP(const ConnectionChoice&, SelectedPath&) override;
    Availability CheckProbe(const Probe&, TimePoint, SelectedPath&) override;
    Availability ConsumeQPInflight(const PathRequest&, const SelectedPath&, std::size_t realIoNum,
                                  TimePoint, QpDebit&) override;
    void ReleaseQPInflight(QpDebit) noexcept override;
    void RecordSend(PathId, TimePoint) noexcept override;
    Status GetQPState(PathId, QpState&) const override;
    Status UpdateQPState(PathId, ChannelState) override;
    std::size_t GetAvailableInflight(ConnectionId, std::optional<QpId>) const;

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
