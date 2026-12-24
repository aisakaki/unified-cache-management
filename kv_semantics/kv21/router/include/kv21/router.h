// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/topology.h"

namespace kv::v21 {

class Router final : public Routes {
public:
    class Builder final : public RouteBuilder {
    public:
        Status Build(const GlobalView&, std::size_t virtualNodes,
                     std::shared_ptr<const Routes>& out) const override;
    };
    ~Router() override;
    Status RouteKeys(KvnsId, Range<const ResolvedKey>, std::vector<NodeId>&) const override;

private:
    Router();
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
