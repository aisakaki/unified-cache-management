// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/view.h"

namespace kv::v21 {

class DPUViewAdaptor final : public ViewAdaptor {
    Status GetAllView(const NodeEndpoint&, std::optional<std::uint64_t>, SourceView&) override;
};
class ASUViewAdaptor final : public ViewAdaptor {
    Status GetAllView(const NodeEndpoint&, std::optional<std::uint64_t>, SourceView&) override;
};
struct ViewServer {
    SourceConfig config;
    std::optional<SourceView> lastGood;
    std::unique_ptr<ViewAdaptor> adaptor;
    Status GetAllView(SourceView&);
};
struct ViewManager::State {
    const RouteBuilder& builder;
    LocalViewExchange* local;
    ViewConfig config;
    std::vector<ViewServer> viewServers;
    std::vector<ViewListener*> listeners;
    std::optional<GlobalEpoch> lastGlobalEpoch;
    void ViewLooper();
    Status AddView(const SourceView&, GlobalView&);
    Status Build(const SharedView&, SnapshotRef&);
    Status Refresh();
};

}  // namespace kv::v21
