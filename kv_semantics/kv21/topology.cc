// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "kv21/topology.h"
#include <algorithm>

namespace kv::v21 {
// Endpoints are a set. A publisher may reorder them during a refresh.
bool SameEndpoint(const NodeEndpoint& a, const NodeEndpoint& b)
{
    return a.ip == b.ip && a.port == b.port && a.protocol == b.protocol &&
           a.numaNode == b.numaNode && a.hcaName == b.hcaName && a.hcaPort == b.hcaPort &&
           a.attrs == b.attrs;
}

Status Snapshot::Compare(const Snapshot& previous, SnapshotDiff& out) const
{
    SnapshotDiff diff;
    for (const auto& item : view.nodeViews) {
        const auto& node = item.second;
        const auto it = previous.view.nodeViews.find(item.first);
        if (it == previous.view.nodeViews.end()) {
            diff.addViews.push_back(node);
            continue;
        }
        const auto& old = it->second;
        if (old.nodeType != node.nodeType ||
            !std::is_permutation(old.endpoints.begin(), old.endpoints.end(),
                                 node.endpoints.begin(), node.endpoints.end(), SameEndpoint)) {
            diff.updateViews.push_back(node);
        }
    }
    for (const auto& item : previous.view.nodeViews) {
        if (!view.nodeViews.count(item.first)) { diff.deleteNodeIds.push_back(item.first); }
    }
    out = std::move(diff);
    return Status::OK();
}

Status Snapshot::RouteKeys(KvnsId ns, Range<const ResolvedKey> keys, std::vector<NodeId>& out) const
{
    if (!router) { return Status::Error(StatusCode::NOT_INITIALIZED, "no snapshot routes"); }
    return router->RouteKeys(ns, keys, out);
}

Status Snapshot::SetNodeViewState(NodeId id, NodeState state)
{
    auto it = view.nodeViews.find(id);
    if (it == view.nodeViews.end()) { return Status::Error(StatusCode::NOT_FOUND, "node"); }
    it->second.state = state;
    return Status::OK();
}

}  // namespace kv::v21
