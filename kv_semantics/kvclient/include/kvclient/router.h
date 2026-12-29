// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// Router builds a hash ring per KVNS for each snapshot and returns Node IDs in input order.

#include "kvclient/base.h"

namespace kvclient {

struct GlobalView;

struct RouterImpl;

// A Router serves a single snapshot version. Readers share its completed rings.
class Router final {
public:
    // Build the KVNS rings for one snapshot and return its immutable router.
    static Status Build(const GlobalView&, std::size_t virtualNodes,
                        std::shared_ptr<const Router>& out);
    // Release all per-namespace rings owned by this Router.
    ~Router();
    // Hash each key together with its KVNS ID, then return NodeIds in input order.
    // Fail when the namespace has no usable ring.
    Status RouteKeys(KvnsId, Range<const ResolvedKey>, std::vector<NodeId>&) const;

private:
    // Create the private routing state populated by Build.
    Router();
    std::unique_ptr<RouterImpl> impl_;
};

}  // namespace kvclient
