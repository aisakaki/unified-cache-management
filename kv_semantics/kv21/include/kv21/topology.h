// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/base.h"

namespace kv::v21 {

enum class ViewRole { Master, LocalSlaver };
enum class ViewMode { Static, Dynamic };
enum class NodeState : std::uint32_t;  // Source-specific vocabulary pending confirmation.
using SourceId = std::uint32_t;
struct NodeView {
    NodeId nodeId;
    NodeId localId;
    Target nodeType;
    std::uint64_t nodeVersion;
    SourceId viewServer;
    NodeState state;
    std::vector<NodeEndpoint> endpoints;
};
struct GlobalView {
    std::unordered_map<NodeId, NodeView> nodeViews;
    std::unordered_map<KvnsId, std::vector<NodeId>> kvnsViews;
};
struct SourceView {
    SourceId id;
    std::uint64_t epoch;
    GlobalView view;
};
struct SharedView {
    GlobalEpoch globalEpoch;
    GlobalView view;  // Logical copy. Never put STL pointers in shared memory.
};
struct SourceConfig {
    SourceId id;
    std::string name;
    Target target;
    std::vector<NodeEndpoint> seeds;
};
struct ViewConfig {
    ViewMode mode;
    ViewRole role;
    std::vector<SourceConfig> sources;
    GlobalView staticView;
    std::size_t virtualNodes;
    std::chrono::minutes refreshInterval;
    std::chrono::minutes refreshTimeout;
};

bool SameEndpoint(const NodeEndpoint& a, const NodeEndpoint& b);

struct SnapshotDiff {
    std::vector<NodeView> addViews;
    std::vector<NodeView> updateViews;
    std::vector<NodeId> deleteNodeIds;
};

class Routes {
public:
    virtual ~Routes() = default;
    // Exactly one NodeId per input position on success; an empty/missing ring fails.
    virtual Status RouteKeys(KvnsId, Range<const ResolvedKey>, std::vector<NodeId>&) const = 0;
};
class RouteBuilder {
public:
    virtual ~RouteBuilder() = default;
    virtual Status Build(const GlobalView&, std::size_t virtualNodes,
                         std::shared_ptr<const Routes>& out) const = 0;
};
struct Snapshot {
    GlobalEpoch globalEpoch;
    GlobalView view;
    std::shared_ptr<const Routes> router;
    Status Compare(const Snapshot& previous, SnapshotDiff& out) const;
    Status RouteKeys(KvnsId, Range<const ResolvedKey>, std::vector<NodeId>&) const;
    // Only mutable before publication. The post-publication writer is not specified.
    Status SetNodeViewState(NodeId, NodeState);
};
using SnapshotRef = std::shared_ptr<const Snapshot>;
class ViewListener {
public:
    virtual ~ViewListener() = default;
    virtual Status NotifyViewUpdate(SnapshotRef candidate) = 0;
};
class SnapshotSource {
public:
    virtual ~SnapshotSource() = default;
    // kInvalidEpoch selects latest; any other value is exact, no truncation or fallback.
    virtual Status GetSnapshot(std::uint64_t epoch, SnapshotRef& out) const = 0;
};

}  // namespace kv::v21
