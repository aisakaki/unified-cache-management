// SPDX-License-Identifier: MIT
#include "kv21/view.h"
#include <iostream>

namespace {
using namespace kv;
using namespace kv::v21;
using namespace std::chrono_literals;
#define REQUIRE(x) do { if (!(x)) { std::cerr << "view:" << __LINE__ << " " #x << '\n'; return 1; } } while (0)

NodeEndpoint Address(const char* ip)
{
    NodeEndpoint endpoint{};
    endpoint.ip = ip;
    endpoint.port = 7480;
    return endpoint;
}
NodeView Node(NodeId id)
{
    NodeView node{};
    node.nodeId = node.localId = id;
    node.endpoints = {Address("10.0.0.1"), Address("10.0.0.2")};
    return node;
}
struct Source : ViewAdaptor {
    explicit Source(SourceId source) : id(source) {}
    SourceId id;
    std::uint64_t epoch{1};
    unsigned failures{};
    unsigned calls{};
    Status GetAllView(const NodeEndpoint&, std::optional<std::uint64_t>, SourceView& out) override
    {
        ++calls;
        if (failures) {
            --failures;
            return Status::Error(StatusCode::IO_ERROR, "source unavailable");
        }
        out.id = id;
        out.epoch = epoch;
        out.view.nodeViews[10] = Node(10);
        out.view.kvnsViews[7] = {10};
        return Status::OK();
    }
};
struct Listener : ViewListener {
    bool reject{};
    unsigned count{};
    SnapshotRef snapshot;
    Status NotifyViewUpdate(SnapshotRef candidate) override
    {
        if (reject) { return Status::Error(StatusCode::IO_ERROR, "listener failure"); }
        ++count;
        snapshot = std::move(candidate);
        return Status::OK();
    }
};
struct Shared : LocalViewExchange {
    std::optional<SharedView> value;
    Status Read(SharedView& out) override
    {
        if (!value) { return Status::Error(StatusCode::NOT_FOUND, "no master"); }
        out = *value;
        return Status::OK();
    }
    Status Publish(const SharedView& input) override
    {
        value = input;
        return Status::OK();
    }
};
struct MockRoutes : Routes {
    Status RouteKeys(KvnsId, Range<const ResolvedKey>, std::vector<NodeId>&) const override
    {
        return Status::Error(StatusCode::UNSUPPORTED, "injected route failure");
    }
};
struct Builder : RouteBuilder {
    Status Build(const GlobalView&, std::size_t, std::shared_ptr<const Routes>& routes) const override
    {
        routes = std::make_shared<MockRoutes>();
        return Status::OK();
    }
};
}  // namespace

int main()
{
    Builder builder;
    Listener a, b;
    ViewConfig cfg{};
    cfg.virtualNodes = 20;
    cfg.staticView.nodeViews[10] = Node(10);
    cfg.staticView.nodeViews[11] = Node(11);
    cfg.staticView.kvnsViews[7] = {10, 11};
    {
        ViewManager invalid(builder, nullptr);
        auto malformed = cfg;
        auto& endpoints = malformed.staticView.nodeViews.at(10).endpoints;
        endpoints[1] = endpoints[0];
        REQUIRE(invalid.Init(malformed).ok() && invalid.RegisterViewUpdateListener(a).ok());
        REQUIRE(!invalid.Start().ok() && a.count == 0 && invalid.Stop().ok());
    }
    ViewManager view(builder, nullptr);
    REQUIRE(!view.Start().ok() && view.Init(cfg).ok());
    REQUIRE(view.RegisterViewUpdateListener(a).ok() && view.RegisterViewUpdateListener(a).ok());
    REQUIRE(view.RegisterViewUpdateListener(b).ok());
    REQUIRE(view.Start().ok() && a.snapshot && a.snapshot == b.snapshot);
    REQUIRE(a.count == 1 && a.snapshot->globalEpoch == 0);
    Snapshot changed = *a.snapshot;
    auto& eps = changed.view.nodeViews[10].endpoints;
    std::swap(eps.front(), eps.back());
    SnapshotDiff diff;
    REQUIRE(changed.Compare(*a.snapshot, diff).ok() && diff.updateViews.empty());
    eps.front().port++;
    changed.view.nodeViews.erase(11);
    changed.view.nodeViews[12] = Node(12);
    REQUIRE(changed.Compare(*a.snapshot, diff).ok());
    REQUIRE(diff.updateViews.size() == 1 && diff.updateViews[0].nodeId == 10);
    REQUIRE(diff.addViews.size() == 1 && diff.addViews[0].nodeId == 12);
    REQUIRE(diff.deleteNodeIds == std::vector<NodeId>{11});
    REQUIRE(changed.SetNodeViewState(10, NodeState{}).ok());
    REQUIRE(!changed.SetNodeViewState(11, NodeState{}).ok());
    std::vector<NodeId> out;
    REQUIRE(changed.RouteKeys(7, {}, out).code == StatusCode::UNSUPPORTED);
    REQUIRE(view.Stop().ok() && !view.RefreshOnce().ok() && a.count == 1);

    Shared exchange;
    ViewManager master(builder, &exchange), slave(builder, &exchange);
    cfg.mode = ViewMode::Dynamic;
    cfg.refreshInterval = cfg.refreshTimeout = 1min;
    cfg.sources = {{2, "two", Target::M900, Node(10).endpoints},
                   {1, "one", Target::M800, Node(10).endpoints}};
    REQUIRE(master.Init(cfg).ok());
    auto x = std::make_unique<Source>(1), y = std::make_unique<Source>(2);
    auto* one = x.get();
    auto* two = y.get();
    one->failures = 2;
    REQUIRE(master.SetAdaptor(1, std::move(x)).ok() && master.SetAdaptor(2, std::move(y)).ok());
    REQUIRE(master.RegisterViewUpdateListener(a).ok());
    REQUIRE(!master.Start().ok() && one->calls == 2 && !exchange.value);
    one->failures = 1;
    REQUIRE(master.Start().ok() && one->calls == 4 && a.count == 2);
    auto initial = a.snapshot;
    REQUIRE(initial->view.nodeViews.size() == 2 && initial->view.kvnsViews.at(7).size() == 2);
    REQUIRE(master.RefreshOnce().ok() && a.snapshot == initial && a.count == 2);
    one->failures = 2;
    ++two->epoch;
    REQUIRE(!master.RefreshOnce().ok() && a.snapshot->globalEpoch != initial->globalEpoch);
    REQUIRE(a.snapshot->view.nodeViews.size() == 2 && a.count == 3);
    a.reject = true;
    ++two->epoch;
    REQUIRE(!master.RefreshOnce().ok() && a.count == 3);
    a.reject = false;
    REQUIRE(master.RefreshOnce().ok() && a.count == 4);
    cfg.role = ViewRole::LocalSlaver;
    REQUIRE(slave.Init(cfg).ok() && slave.RegisterViewUpdateListener(b).ok() && slave.Start().ok());
    REQUIRE(a.snapshot != b.snapshot && b.snapshot->globalEpoch == a.snapshot->globalEpoch);
    REQUIRE(a.snapshot->view.kvnsViews == b.snapshot->view.kvnsViews);
    REQUIRE(slave.Stop().ok() && master.Stop().ok());
    std::cout << "V1 V2 V3 PASS\n";
}
