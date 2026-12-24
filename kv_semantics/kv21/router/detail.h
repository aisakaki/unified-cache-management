// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/router.h"

namespace kv::v21 {

struct Router::State {
    struct VirtualNode {
        std::uint64_t position;
        NodeId node;
    };
    using Ring = std::vector<VirtualNode>;
    std::unordered_map<KvnsId, Ring> dhtViews;
    Status BuildRing(KvnsId, Range<const NodeId>, std::size_t virtualNodes);
    Status Locate(KvnsId, const ResolvedKey&, NodeId&) const;
};

}  // namespace kv::v21
