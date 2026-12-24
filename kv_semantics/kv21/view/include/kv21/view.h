// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/topology.h"

namespace kv::v21 {

class ViewAdaptor {
public:
    virtual ~ViewAdaptor() = default;
    virtual Status GetAllView(const NodeEndpoint&, std::optional<std::uint64_t> previousEpoch,
                              SourceView&) = 0;
};
class LocalViewExchange {
public:
    virtual ~LocalViewExchange() = default;
    virtual Status Publish(const SharedView&) = 0;
    virtual Status Read(SharedView&) = 0;
};
class ViewManager final {
public:
    ViewManager(const RouteBuilder&, LocalViewExchange*);
    ~ViewManager();
    Status Init(const ViewConfig&);
    // Experimental source injection. Configure after Init and before Start.
    Status SetAdaptor(SourceId, std::unique_ptr<ViewAdaptor>);
    Status RegisterViewUpdateListener(ViewListener&);  // Borrow until Stop joins notifier.
    Status Start();  // First candidate after both registrations.
    // Trigger one serialized refresh without waiting for the timer.
    Status RefreshOnce();
    Status Stop();

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
