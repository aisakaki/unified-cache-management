// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "detail.h"

#include <algorithm>
#include <cstdio>
#include <random>
#include <unordered_set>

#define XXH_INLINE_ALL
#include "../../src/common/third_party/xxhash/xxhash.h"

namespace kv::v21 {
namespace {
using Clock = std::chrono::steady_clock;

Status Invalid(const char* reason)
{
    return Status::Error(StatusCode::INVALID_ARGUMENT, reason);
}

std::uint32_t HashId(const std::string& key)
{
    return XXH32(key.data(), key.size(), 0);
}

// Experimental framing for the source-local identity. Both separators and seed
// need to be checked against the server before heterogeneous clients interoperate.
NodeId GlobalId(SourceId source, NodeId local)
{
    return HashId(std::to_string(source) + "_" + std::to_string(local));
}

Status Validate(const GlobalView& view)
{
    for (const auto& member : view.nodeViews) {
        const auto& endpoints = member.second.endpoints;
        if (member.first != member.second.nodeId || endpoints.empty()) {
            return Invalid("missing node identity or endpoint");
        }
        for (std::size_t i = 0; i < endpoints.size(); ++i) {
            for (std::size_t j = 0; j < i; ++j) {
                if (SameEndpoint(endpoints[i], endpoints[j])) {
                    return Invalid("duplicate endpoint");
                }
            }
        }
    }
    for (const auto& ns : view.kvnsViews) {
        for (auto node : ns.second) {
            if (!view.nodeViews.count(node)) { return Invalid("unknown KVNS member"); }
        }
    }
    return Status::OK();
}
}  // namespace

// These protocols require external APIs. Dynamic tests supply real ViewAdaptor
// implementations at the source boundary rather than silently using static data.
Status DPUViewAdaptor::GetAllView(const NodeEndpoint&, std::optional<std::uint64_t>, SourceView&)
{
    return Status::Error(StatusCode::UNSUPPORTED, "CephMonitor client not linked");
}
Status ASUViewAdaptor::GetAllView(const NodeEndpoint&, std::optional<std::uint64_t>, SourceView&)
{
    return Status::Error(StatusCode::UNSUPPORTED, "Native view client not linked");
}

Status ViewServer::GetAllView(SourceView& result, TimePoint deadline)
{
    std::vector<NodeEndpoint> candidates;
    std::optional<std::uint64_t> epoch;
    static thread_local std::mt19937 random{std::random_device{}()};
    if (lastGood) {
        epoch = lastGood->epoch;
        std::vector<const NodeView*> nodes;
        for (const auto& item : lastGood->view.nodeViews) { nodes.push_back(&item.second); }
        // Shuffle nodes, not addresses. A node with multiple ports should not
        // be more likely than its peers to receive the first refresh attempt.
        std::shuffle(nodes.begin(), nodes.end(), random);
        for (const auto* node : nodes) {
            const auto& addresses = node->endpoints;
            candidates.insert(candidates.end(), addresses.begin(), addresses.end());
        }
    }
    if (candidates.empty()) {
        candidates = config.seeds;
        std::shuffle(candidates.begin(), candidates.end(), random);
    }
    auto failure = Status::Error(StatusCode::NOT_FOUND, "no seed address");
    for (const auto& endpoint : candidates) {
        if (Clock::now() >= deadline) { return Status::Error(StatusCode::TIMEOUT, "view deadline"); }
        SourceView candidate{};
        failure = adaptor->GetAllView(endpoint, epoch, candidate);
        if (Clock::now() >= deadline) { return Status::Error(StatusCode::TIMEOUT, "view deadline"); }
        if (!failure.ok()) { continue; }
        if (candidate.id != config.id) {
            failure = Invalid("source identity mismatch");
            continue;
        }
        if (epoch && *epoch == candidate.epoch) {
            result = *lastGood;
            return Status::OK();
        }
        failure = Validate(candidate.view);
        if (!failure.ok()) { continue; }
        for (auto& item : candidate.view.nodeViews) { item.second.nodeType = config.target; }
        result = std::move(candidate);
        return Status::OK();
    }
    return failure;
}

Status ViewManager::State::AddView(const SourceView& source, GlobalView& merged)
{
    for (const auto& entry : source.view.nodeViews) {
        auto node = entry.second;
        node.localId = entry.first;
        node.nodeId = GlobalId(source.id, entry.first);
        node.viewServer = source.id;
        const auto id = node.nodeId;
        if (!merged.nodeViews.emplace(id, std::move(node)).second) {
            return Invalid("global NodeId collision");
        }
    }
    for (const auto& ns : source.view.kvnsViews) {
        auto& members = merged.kvnsViews[ns.first];
        for (auto id : ns.second) { members.push_back(GlobalId(source.id, id)); }
    }
    return Status::OK();
}

Status ViewManager::State::Build(const SharedView& source, SnapshotRef& result)
{
    auto status = Validate(source.view);
    if (!status.ok()) { return status; }
    auto snapshot = std::make_shared<Snapshot>();
    snapshot->globalEpoch = source.globalEpoch;
    snapshot->view = source.view;
    status = builder.Build(snapshot->view, config.virtualNodes, snapshot->router);
    if (!status.ok()) { return status; }
    if (!snapshot->router) { return Invalid("empty route builder result"); }
    result = std::move(snapshot);
    return Status::OK();
}

Status ViewManager::State::Refresh()
{
    SharedView shared{};
    Status warning = Status::OK();
    if (config.mode == ViewMode::Static) {
        shared.view = config.staticView;  // Static epoch 0 is valid and explicitly selectable.
    } else if (config.role == ViewRole::LocalSlaver) {
        auto status = local->Read(shared);
        if (!status.ok()) { return status; }
    } else {
        std::string version;
        const auto deadline = Clock::now() + config.refreshTimeout;
        for (auto& server : viewServers) {
            SourceView fetched{};
            auto status = server.GetAllView(fetched, deadline);
            if (!status.ok()) {
                if (!server.lastGood) { return status; }
                if (warning.ok()) { warning = status; }
                fetched = *server.lastGood;  // A failed refresh is never a delete.
            }
            status = AddView(fetched, shared.view);
            if (!status.ok()) { return status; }
            version += std::to_string(fetched.id) + "_" + std::to_string(fetched.epoch) + ";";
            server.lastGood = std::move(fetched);
        }
        shared.globalEpoch = HashId(version);
    }
    if (lastGlobalEpoch == shared.globalEpoch) { return warning; }
    SnapshotRef snapshot;
    auto status = Build(shared, snapshot);
    if (!status.ok()) { return status; }
    if (local && config.role == ViewRole::Master) {
        status = local->Publish(shared);
        if (!status.ok()) { return status; }
    }
    // Registration order matters for this experiment: update queues before CM
    // publication. A listener failure stops publication; retry the same epoch.
    for (auto* listener : listeners) {
        status = listener->NotifyViewUpdate(snapshot);
        if (!status.ok()) { return status; }
    }
    lastGlobalEpoch = shared.globalEpoch;
    return warning;
}

Status ViewManager::State::RefreshGuarded()
{
    {
        std::lock_guard<std::mutex> lock(lifecycle);
        if (!running) { return Status::Error(StatusCode::NOT_INITIALIZED, "view stopped"); }
        if (refreshOwner != std::thread::id{}) {
            return Status::Error(StatusCode::RESOURCE_BUSY, "concurrent view refresh");
        }
        refreshOwner = std::this_thread::get_id();
    }
    Status result;
    try {
        result = Refresh();
    } catch (...) {
        result = Status::Error(StatusCode::INTERNAL_ERROR, "view callback failed");
    }
    {
        std::lock_guard<std::mutex> lock(lifecycle);
        refreshOwner = {};
        wake.notify_all();
    }
    return result;
}

void ViewManager::State::ViewLooper()
{
    std::unique_lock<std::mutex> lock(lifecycle);
    while (running && !wake.wait_for(lock, config.refreshInterval, [&] { return !running; })) {
        lock.unlock();
        auto status = RefreshGuarded();
        if (!status.ok()) { std::fprintf(stderr, "view refresh: %s\n", status.message.c_str()); }
        lock.lock();
    }
}

ViewManager::ViewManager(const RouteBuilder& builder, LocalViewExchange* local)
    : state_(std::make_unique<State>(builder, local)) {}
ViewManager::~ViewManager() { Stop(); }

Status ViewManager::Init(const ViewConfig& config)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.lifecycle);
    if (s.running || s.stopping) {
        return Status::Error(StatusCode::RESOURCE_BUSY, "view active");
    }
    if (!config.virtualNodes) { return Invalid("virtualNodes must be positive"); }
    std::vector<ViewServer> servers;
    if (config.mode == ViewMode::Dynamic) {
        if (config.refreshInterval.count() <= 0 || config.refreshTimeout.count() <= 0) {
            return Invalid("refresh settings must be positive");
        }
        if (config.role == ViewRole::LocalSlaver) {
            if (!s.local) { return Invalid("missing local view exchange"); }
        } else {
            if (config.sources.empty()) { return Invalid("missing dynamic sources"); }
            std::unordered_set<std::string> names;
            std::unordered_set<SourceId> ids;
            for (auto source : config.sources) {
                if (source.name.empty() || source.seeds.empty() || !names.insert(source.name).second ||
                    !ids.insert(source.id).second) {
                    return Invalid("missing seeds or invalid source identity");
                }
                ViewServer server{};
                server.config = std::move(source);
                if (server.config.target == Target::M800) {
                    server.adaptor = std::make_unique<DPUViewAdaptor>();
                } else {
                    server.adaptor = std::make_unique<ASUViewAdaptor>();
                }
                servers.push_back(std::move(server));
            }
            std::sort(servers.begin(), servers.end(), [](const auto& a, const auto& b) {
                return a.config.id < b.config.id;
            });
        }
    }
    s.config = config;
    s.viewServers = std::move(servers);
    s.lastGlobalEpoch.reset();
    s.initialized = true;
    return Status::OK();
}

Status ViewManager::SetAdaptor(SourceId id, std::unique_ptr<ViewAdaptor> adaptor)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.lifecycle);
    if (s.running || s.stopping || !adaptor) { return Invalid("cannot replace adaptor"); }
    for (auto& server : s.viewServers) {
        if (server.config.id == id) {
            server.adaptor = std::move(adaptor);
            return Status::OK();
        }
    }
    return Status::Error(StatusCode::NOT_FOUND, "source not configured");
}

Status ViewManager::RegisterViewUpdateListener(ViewListener& listener)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.lifecycle);
    if (s.running || s.stopping) { return Status::Error(StatusCode::RESOURCE_BUSY, "view active"); }
    if (std::find(s.listeners.begin(), s.listeners.end(), &listener) == s.listeners.end()) {
        s.listeners.push_back(&listener);
    }
    return Status::OK();
}

Status ViewManager::Start()
{
    auto& s = *state_;
    {
        std::lock_guard<std::mutex> lock(s.lifecycle);
        if (!s.initialized) { return Status::Error(StatusCode::NOT_INITIALIZED, "view unconfigured"); }
        if (s.running || s.stopping) { return Status::Error(StatusCode::RESOURCE_BUSY, "view active"); }
        s.running = true;
    }
    auto status = s.RefreshGuarded();
    std::lock_guard<std::mutex> lock(s.lifecycle);
    if (!s.running) { return Status::Error(StatusCode::CANCELED, "view stopped during start"); }
    if (status.ok() && s.config.mode == ViewMode::Dynamic) {
        try {
            s.looper = std::thread(&State::ViewLooper, &s);
        } catch (...) {
            status = Status::Error(StatusCode::INTERNAL_ERROR, "cannot start view thread");
        }
    }
    if (!status.ok()) { s.running = false; }
    return status;
}

Status ViewManager::RefreshOnce() { return state_->RefreshGuarded(); }

Status ViewManager::Stop()
{
    auto& s = *state_;
    std::unique_lock<std::mutex> lock(s.lifecycle);
    if (s.refreshOwner == std::this_thread::get_id() || s.stopping) {
        return Status::Error(StatusCode::RESOURCE_BUSY, "view stop reentered");
    }
    s.stopping = true;
    s.running = false;
    s.wake.notify_all();
    s.wake.wait(lock, [&] { return s.refreshOwner == std::thread::id{}; });
    lock.unlock();
    if (s.looper.joinable()) { s.looper.join(); }
    lock.lock();
    s.listeners.clear();
    s.lastGlobalEpoch.reset();
    s.stopping = false;
    return Status::OK();
}

}  // namespace kv::v21
