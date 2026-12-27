// SPDX-License-Identifier: MIT
#include "kv21/connection.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <iostream>
#include <mutex>
#include <set>
#include <thread>

namespace {
using namespace kv;
using namespace kv::v21;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

#define REQUIRE(x) do { if (!(x)) { std::cerr << "connection:" << __LINE__ << " " #x << '\n'; return false; } } while (0)

template<class Predicate> bool Eventually(Predicate p)
{
    const auto limit = Clock::now() + 3500ms;
    while (Clock::now() < limit) {
        if (p()) { return true; }
        std::this_thread::sleep_for(2ms);
    }
    return p();
}

struct ProviderDouble final : Provider {
    std::atomic<bool> offline{false};
    std::atomic<int> created{0}, deleted{0}, attempted{0}, wrongRole{0};
    std::mutex lock;
    std::set<ConnectionId> live;
    std::deque<QpEvent> errors;
    std::condition_variable handshake;
    bool earlyFatal{};
    bool waitingForWatcher{};
    std::atomic<bool> eventProcessed{false};
    bool holdExtraEndpoint{};
    std::atomic<bool> creatingExtra{false};

    void FailQP(PathId path)
    {
        std::lock_guard<std::mutex> hold(lock);
        errors.push_back({path, 42});
    }
    Status RequestQPError(PathId path) override
    {
        std::lock_guard<std::mutex> hold(lock);
        if (!live.count(path.connId)) {
            return Status::Error(StatusCode::NOT_FOUND, "unknown connection");
        }
        errors.push_back({path, 42});
        return Status::OK();
    }
    bool Alive(ConnectionId id)
    {
        std::lock_guard<std::mutex> hold(lock);
        return live.count(id) != 0;
    }
    Status CreateConnection(const ConnectionSpec& spec, NegotiatedPath& path) override
    {
        ++attempted;
        if (offline) { return Status::Error(StatusCode::CONNECTION_ERROR, "offline"); }
        if (spec.source.role != SourceRole::Primary) { ++wrongRole; }
        std::unique_lock<std::mutex> hold(lock);
        if (!live.insert(spec.id).second) { return Status::Error(StatusCode::INTERNAL_ERROR, "ABA"); }
        path = {};
        path.qps = {{0, false, 4}, {1, false, 8}};
        if (spec.target == Target::M900) { path.qps.push_back({2, true, 2}); }
        path.maxIo = {{Command::Load, 16}, {Command::Exist, 8}, {Command::Delete, 8}};
        path.mtuBytes = 4096;
        path.nic = 8;
        path.protectionDomain = 19;
        if (holdExtraEndpoint && spec.destination.ip == "10.0.0.4") {
            creatingExtra = true;
            handshake.wait_for(hold, 3s, [&] { return !holdExtraEndpoint; });
            creatingExtra = false;
        }
        if (earlyFatal) {
            // Hold CreateConnection until the watcher has already polled again.
            // This forces event processing before CM can install the QP list.
            waitingForWatcher = true;
            errors.push_back({{spec.id, 0}, 42});
            handshake.wait_for(hold, 2s, [&] { return eventProcessed.load(); });
            waitingForWatcher = false;
        }
        ++created;
        return Status::OK();
    }
    Status DeleteConnection(ConnectionId id) override
    {
        std::lock_guard<std::mutex> hold(lock);
        if (live.erase(id) != 1) { return Status::Error(StatusCode::NOT_FOUND, "double delete"); }
        ++deleted;
        return Status::OK();
    }
    Status PollQPEvent(QpEvent& event) override
    {
        std::lock_guard<std::mutex> hold(lock);
        if (errors.empty()) {
            if (waitingForWatcher) {
                eventProcessed = true;
                handshake.notify_all();
            }
            return Status::Error(StatusCode::IN_PROGRESS, "empty");
        }
        event = errors.front();
        errors.pop_front();
        return Status::OK();
    }
    static Status Unexpected() { return Status::Error(StatusCode::UNSUPPORTED, "not a CM dependency"); }
    Status Init(const IoLimits&, const ConnectionOptions&) override { return Unexpected(); }
    Status Start(const BufferLayout&) override { return Unexpected(); }
    Status Quiesce() override { return Unexpected(); }
    Status Shutdown() override { return Unexpected(); }
    Status CheckWritersStopped(WRGroupId) const override { return Unexpected(); }
    Status Malloc(std::size_t, MemType, MemAddr&) override { return Unexpected(); }
    Status Free(MemType, MemAddr&) override { return Unexpected(); }
    Status RegisterRegions(Range<const MemoryRegion>, std::vector<RegisteredMemory>&,
                           std::vector<RegistrationOutcome>&) override { return Unexpected(); }
    Status UnregisterRegions(Range<const RegisteredMemory>,
                             std::vector<RegistrationOutcome>&) override { return Unexpected(); }
    Status ResolveMemory(const SelectedPath&, Range<const Buffer>, Range<MrUse>) const override
    {
        return Unexpected();
    }
    Status AsyncSend(const SealedGroup&, const MemAddr&, const MemAddr&) noexcept override
    {
        return Unexpected();
    }
};
struct IngressDouble final : TransportIngress {
    std::mutex lock;
    std::vector<Probe> probes;
    Status AddSubTasks(const TaskRef& task, Range<EnqueueOutcome> outcomes) override
    {
        std::lock_guard<std::mutex> hold(lock);
        if (outcomes.size != task->subTasks.size()) {
            return Status::Error(StatusCode::INVALID_ARGUMENT, "outcomes mismatch");
        }
        for (std::size_t i = 0; i < outcomes.size; ++i) {
            probes.push_back(task->subTasks.at(i)->keepAlive.value());
            outcomes.data[i].status = Status::OK();
        }
        return Status::OK();
    }
    bool Contains(PathId path)
    {
        std::lock_guard<std::mutex> hold(lock);
        for (const auto& probe : probes) {
            if (probe.node == 10 && probe.target.connId == path.connId &&
                probe.target.qpId == path.qpId) { return true; }
        }
        return false;
    }
    void Clear()
    {
        std::lock_guard<std::mutex> hold(lock);
        probes.clear();
    }
};

ConnectionOptions Config()
{
    ConnectionOptions cfg{};
    cfg.snapshotCapacity = 2;
    cfg.maxInflightIo = 8;
    cfg.dataQps = 2;
    cfg.sources = {{NodeEndpoint{}, SourceRole::Primary, 1},
                   {NodeEndpoint{}, SourceRole::Standby, 2}};
    cfg.sources[0].endpoint.ip = "10.0.0.1";
    cfg.sources[1].endpoint.ip = "10.0.0.2";
    cfg.reconnectDelays = {1s};
    return cfg;
}

SnapshotRef View(GlobalEpoch epoch, bool withNode = true)
{
    auto s = std::make_shared<Snapshot>();
    s->globalEpoch = epoch;
    if (withNode) {
        NodeView node{};
        node.nodeId = 10;
        node.nodeType = Target::M900;
        node.endpoints.emplace_back();
        node.endpoints.back().ip = "10.0.0.3";
        s->view.nodeViews[10] = node;
        s->view.kvnsViews[7] = {10};
    }
    return s;
}
constexpr PathRequest load{10, Command::Load, std::nullopt};
constexpr PathRequest query{10, Command::Exist, std::nullopt};

bool Publication()
{
    ProviderDouble d;
    IngressDouble t;
    ConnectionManager cm(d, t);
    auto cfg = Config();
    REQUIRE(cm.Start(cfg).ok() && !cm.Start(cfg).ok());
    REQUIRE(cm.NotifyViewUpdate(View(0, false)).ok());
    SnapshotRef old, current;
    REQUIRE(cm.GetSnapshot(kInvalidEpoch, old).ok() && old->globalEpoch == 0);
    d.offline = true;
    const auto start = Clock::now();
    REQUIRE(cm.NotifyViewUpdate(View(41)).ok());
    REQUIRE(cm.GetSnapshot(kInvalidEpoch, current).ok() && current == old);
    REQUIRE(cm.GetSnapshot(41, current).code == StatusCode::NOT_FOUND);
    REQUIRE(Eventually([&] {
        return cm.GetSnapshot(kInvalidEpoch, current).ok() && current->globalEpoch == 41;
    }));
    const auto elapsed = Clock::now() - start;
    REQUIRE(elapsed >= 1s && elapsed < 2000ms);
    REQUIRE(!cm.GetSnapshot((1ULL << 32) + 41, current).ok());
    REQUIRE(cm.GetSnapshot(0, current).ok() && current == old);
    REQUIRE(cm.GetSnapshot(kInvalidEpoch, current).ok() && current->globalEpoch == 41);
    ConnectionChoice path{};
    REQUIRE(cm.SelectConnection(load, path) == Availability::NoPath);
    d.offline = false;
    REQUIRE(Eventually([&] { return cm.SelectConnection(load, path) == Availability::Ready; }));
    REQUIRE(d.attempted >= 2 && d.wrongRole == 0 && d.created == 1);
    REQUIRE(cm.NotifyViewUpdate(View(42)).ok());
    REQUIRE(!cm.GetSnapshot(0, current).ok() && old->globalEpoch == 0 && old->view.nodeViews.empty());
    REQUIRE(cm.GetSnapshot(41, current).ok() && current->globalEpoch == 41);
    REQUIRE(cm.GetSnapshot(kInvalidEpoch, current).ok() && current->globalEpoch == 42);
    REQUIRE(d.created == 1 && cm.Stop().code == StatusCode::RESOURCE_BUSY);
    path = {};
    REQUIRE(cm.Stop().ok() && d.created == d.deleted);
    REQUIRE(cm.Start(cfg).ok() && cm.NotifyViewUpdate(View(0)).ok());
    REQUIRE(cm.Stop().ok() && d.created == d.deleted);
    return true;
}

bool Preflight()
{
    ProviderDouble d;
    IngressDouble t;
    ConnectionManager cm(d, t);
    auto cfg = Config();
    REQUIRE(cm.Start(cfg).ok());
    auto first = View(1);
    SnapshotRef published;
    REQUIRE(cm.ValidateViewUpdate(first).ok() && cm.ValidateViewUpdate(first).ok());
    REQUIRE(!cm.GetSnapshot(kInvalidEpoch, published).ok() && d.attempted == 0);
    REQUIRE(cm.NotifyViewUpdate(first).ok() && !cm.ValidateViewUpdate(first).ok());
    {
        ConnectionChoice original{}, after{};
        REQUIRE(cm.SelectConnection(load, original) == Availability::Ready && original.id == 1);
        auto bad = std::make_shared<Snapshot>(*View(2, false));
        auto node = first->view.nodeViews.at(10);
        node.nodeId = 11;
        node.endpoints.push_back(node.endpoints.front());
        bad->view.nodeViews.emplace(11, node);
        bad->view.kvnsViews[7] = {11};
        REQUIRE(cm.ValidateViewUpdate(bad).code == StatusCode::INVALID_ARGUMENT);
        REQUIRE(cm.NotifyViewUpdate(bad).code == StatusCode::INVALID_ARGUMENT);
        REQUIRE(cm.ValidateViewUpdate(View(2, false)).ok());
        REQUIRE(cm.GetSnapshot(kInvalidEpoch, published).ok() && published == first);
        REQUIRE(cm.SelectConnection(load, after) == Availability::Ready && original.id == after.id);
        REQUIRE(d.created == 1 && d.deleted == 0);
    }
    REQUIRE(cm.Stop().ok() && d.deleted == 1);

    // 256 * 256 new paths cannot fit the 16-bit ID space. Neither preflight
    // nor publication may enqueue even one task on this error.
    cfg.sources.resize(256, cfg.sources.front());
    for (std::size_t i = 0; i < cfg.sources.size(); ++i) {
        cfg.sources[i].gidIndex = static_cast<std::uint32_t>(i);
    }
    auto large = std::make_shared<Snapshot>();
    for (NodeId i = 1; i <= 256; ++i) {
        auto node = first->view.nodeViews.at(10);
        node.nodeId = i;
        large->view.nodeViews.emplace(i, node);
    }
    REQUIRE(cm.Start(cfg).ok());
    REQUIRE(cm.ValidateViewUpdate(large).code == StatusCode::RESOURCE_BUSY);
    REQUIRE(cm.NotifyViewUpdate(large).code == StatusCode::RESOURCE_BUSY);
    REQUIRE(!cm.GetSnapshot(kInvalidEpoch, published).ok());
    REQUIRE(cm.Stop().ok() && d.attempted == 1);
    return true;
}

bool EarlyFatal()
{
    ProviderDouble d;
    d.earlyFatal = true;
    IngressDouble t;
    ConnectionManager cm(d, t);
    REQUIRE(cm.Start(Config()).ok() && cm.NotifyViewUpdate(View(1)).ok());
    {
        ConnectionChoice data{};
        SelectedPath path{};
        QpState status{};
        REQUIRE(d.eventProcessed.load());
        REQUIRE(cm.SelectConnection(load, data) == Availability::Ready);
        REQUIRE(cm.GetQPState({data.id, 0}, status).ok());
        REQUIRE(status.channel == ChannelState::Failed && status.inflightIo == 0);
        REQUIRE(cm.SelectQP(data, 1, path) == Availability::Ready && path.id.qpId == 1);
        REQUIRE(cm.GetAvailableInflight(data.id, std::nullopt) == 10);
    }
    REQUIRE(cm.Stop().ok() && d.created == 1 && d.deleted == 1);
    return true;
}

bool Selection()
{
    ProviderDouble d;
    IngressDouble t;
    ConnectionManager cm(d, t);
    REQUIRE(cm.Start(Config()).ok() && cm.NotifyViewUpdate(View(1)).ok());
    {
        ConnectionChoice data{}, control{};
        REQUIRE(cm.HasAvailableConnection(load) == Availability::Ready);
        REQUIRE(cm.HasAvailableConnection({77, Command::Load, std::nullopt}) == Availability::NoPath);
        REQUIRE(cm.SelectConnection(load, data) == Availability::Ready && !data.useAdmin);
        REQUIRE(cm.GetAvailableInflight(data.id, std::nullopt) == 14);
        REQUIRE(cm.SelectConnection(query, control) == Availability::Ready && control.useAdmin);
        SelectedPath a{}, b{}, admin{};
        REQUIRE(cm.SelectAdminQP(control, admin) == Availability::Ready && admin.id.qpId == 2);
        REQUIRE(cm.SelectQP(data, 4, a) == Availability::Ready && a.id.qpId == 0);
        REQUIRE(cm.SelectQP(data, 4, b) == Availability::Ready && b.id.qpId == 1);
        REQUIRE(cm.SelectQP(data, 16, b) == Availability::Ready && b.id.qpId == 1);
        REQUIRE(b.diskLimit == 16 && b.mtuBytes == 4096 && b.nic == 8 && b.protectionDomain == 19);
        for (unsigned i = 1; i <= 129; ++i) {
            QpDebit debit;
            REQUIRE(cm.ConsumeQPInflight(load, a, 2, Clock::now(), debit) == Availability::Ready);
            REQUIRE(debit.signaled == (i == 128));
            REQUIRE(cm.GetAvailableInflight(data.id, QpId{0}) == 2);
            cm.ReleaseQPInflight(std::move(debit));
            cm.ReleaseQPInflight(std::move(debit));
            REQUIRE(cm.GetAvailableInflight(data.id, QpId{0}) == 4);
        }
        QpDebit first, second, denied;
        REQUIRE(cm.ConsumeQPInflight(load, a, 4, Clock::now(), first) == Availability::Ready);
        REQUIRE(cm.ConsumeQPInflight(load, b, 8, Clock::now(), second) == Availability::Ready);
        REQUIRE(cm.ConsumeQPInflight(load, a, 1, Clock::now(), denied) == Availability::NoCredit);
        REQUIRE(cm.HasAvailableConnection(load) == Availability::NoCredit);
        REQUIRE(cm.HasAvailableConnection(query) == Availability::Ready);
        REQUIRE(cm.SelectConnection(load, data) == Availability::NoCredit);
        REQUIRE(cm.SelectConnection(query, control) == Availability::Ready);
        REQUIRE(cm.SelectQP(data, 1, b) == Availability::NoCredit);
        cm.ReleaseQPInflight(std::move(first));
        cm.ReleaseQPInflight(std::move(second));
        std::vector<QpDebit> attempts(16);
        std::vector<std::thread> senders;
        std::atomic<unsigned> won{0};
        for (std::size_t i = 0; i < attempts.size(); ++i) {
            senders.emplace_back([&, i] {
                if (cm.ConsumeQPInflight(load, b, 1, Clock::now(), attempts[i]) == Availability::Ready) {
                    ++won;
                }
            });
        }
        for (auto& sender : senders) { sender.join(); }
        REQUIRE(won == 8 && cm.GetAvailableInflight(data.id, QpId{1}) == 0);
        for (auto& debit : attempts) { cm.ReleaseQPInflight(std::move(debit)); }
        REQUIRE(cm.GetAvailableInflight(data.id, QpId{1}) == 8);
    }
    REQUIRE(cm.Stop().ok() && d.wrongRole == 0 && d.created == d.deleted);
    return true;
}

bool Failure()
{
    ProviderDouble d;
    IngressDouble t;
    ConnectionManager cm(d, t);
    REQUIRE(cm.Start(Config()).ok() && cm.NotifyViewUpdate(View(1)).ok());
    ConnectionChoice old{}, next{};
    REQUIRE(cm.SelectConnection(load, old) == Availability::Ready);
    SelectedPath a{}, b{};
    REQUIRE(cm.SelectQP(old, 4, a) == Availability::Ready && a.id.qpId == 0);
    QpDebit debit, denied;
    REQUIRE(cm.ConsumeQPInflight(load, a, 2, Clock::now(), debit) == Availability::Ready);
    d.FailQP(a.id);
    QpState state{};
    REQUIRE(Eventually([&] {
        return cm.GetQPState(a.id, state).ok() && state.channel == ChannelState::Draining;
    }));
    REQUIRE(state.inflightIo == 2 && state.availableIo == 0);
    REQUIRE(cm.GetAvailableInflight(old.id, a.id.qpId) == 0);
    REQUIRE(cm.ConsumeQPInflight(load, a, 1, Clock::now(), denied) == Availability::NoPath);
    REQUIRE(cm.SelectQP(old, 4, b) == Availability::Ready && b.id.qpId == 1);
    cm.ReleaseQPInflight(std::move(debit));
    REQUIRE(cm.GetQPState(a.id, state).ok() && state.channel == ChannelState::Failed);
    REQUIRE(cm.ConsumeQPInflight(load, b, 1, Clock::now(), debit) == Availability::Ready);
    const auto previous = old.id;
    const auto original = b.id;
    NodeId node{};
    REQUIRE(cm.GetNodeId(previous, node).ok() && node == 10);
    // A response timeout stops just the original QP. A provider event is
    // asynchronous and must neither return its IO nor kill an unrelated QP.
    REQUIRE(cm.UpdateQPState(original, ChannelState::Draining).ok());
    REQUIRE(d.RequestQPError(original).ok());
    REQUIRE(cm.ConsumeQPInflight(load, b, 1, Clock::now(), denied) == Availability::NoPath);
    REQUIRE(cm.GetQPState(original, state).ok() && state.inflightIo == 1);
    REQUIRE(state.channel == ChannelState::Draining && state.availableIo == 0);
    REQUIRE(cm.HasAvailableConnection(load) == Availability::NoPath);
    REQUIRE(cm.HasAvailableConnection(query) == Availability::Ready);
    REQUIRE(d.Alive(previous));
    // Drain the last active QP. Even after a full recovery scan the outstanding
    // debit must pin the original connection and its node mapping.
    REQUIRE(cm.UpdateQPState({previous, 2}, ChannelState::Draining).ok());
    a = {};
    b = {};
    old = {};
    std::this_thread::sleep_for(1100ms);
    REQUIRE(cm.GetQPState(original, state).ok() && state.inflightIo == 1);
    REQUIRE(cm.GetNodeId(previous, node).ok() && node == 10 && d.Alive(previous));
    cm.ReleaseQPInflight(std::move(debit));
    REQUIRE(Eventually([&] {
        return cm.SelectConnection(load, next) == Availability::Ready && next.id != previous;
    }));
    REQUIRE(!d.Alive(previous) && d.Alive(next.id));
    REQUIRE(cm.GetNodeId(previous, node).code == StatusCode::NOT_FOUND);
    REQUIRE(!d.RequestQPError(original).ok());
    REQUIRE(cm.GetAvailableInflight(next.id, std::nullopt) == 14);
    REQUIRE(cm.SelectQP(next, 4, a) == Availability::Ready);
    REQUIRE(cm.ConsumeQPInflight(load, a, 1, Clock::now(), debit) == Availability::Ready);
    REQUIRE(cm.NotifyViewUpdate(View(2, false)).ok());
    ConnectionChoice none{};
    REQUIRE(cm.SelectConnection(load, none) == Availability::NoPath && d.Alive(next.id));
    REQUIRE(cm.GetNodeId(next.id, node).ok() && node == 10);
    REQUIRE(cm.GetQPState(a.id, state).ok() && state.connection == ConnectionState::Deleting);
    REQUIRE(cm.ConsumeQPInflight(load, a, 1, Clock::now(), denied) == Availability::NoPath);
    cm.ReleaseQPInflight(std::move(debit));
    REQUIRE(d.Alive(next.id));
    auto id = next.id;
    a = {};
    b = {};
    old = {};
    next = {};
    REQUIRE(Eventually([&] {
        return !d.Alive(id) && cm.GetNodeId(id, node).code == StatusCode::NOT_FOUND;
    }));
    REQUIRE(cm.Stop().ok() && d.created == d.deleted);
    return true;
}

bool Probes()
{
    ProviderDouble d;
    IngressDouble t;
    ConnectionManager cm(d, t);
    auto cfg = Config();
    cfg.keepAliveInterval = 50ms;
    cfg.keepAliveTimeout = 500ms;
    REQUIRE(cm.Start(cfg).ok() && cm.NotifyViewUpdate(View(1)).ok());
    {
        ConnectionChoice data{};
        SelectedPath a{}, b{}, original{};
        REQUIRE(cm.SelectConnection(load, data) == Availability::Ready);
        REQUIRE(cm.SelectQP(data, 4, a) == Availability::Ready);
        REQUIRE(cm.SelectQP(data, 4, b) == Availability::Ready);
        QpDebit busy;
        QpState state{};
        REQUIRE(cm.GetQPState(a.id, state).ok());
        const auto activated = state.lastSendTime;
        REQUIRE(cm.ConsumeQPInflight(load, a, 1, Clock::now(), busy) == Availability::Ready);
        REQUIRE(cm.GetQPState(a.id, state).ok() && state.lastSendTime == activated);
        t.Clear();
        REQUIRE(Eventually([&] { return t.Contains(b.id); }));
        REQUIRE(!t.Contains(a.id));
        const Probe probe{10, b.id};
        REQUIRE(cm.CheckProbe(probe, Clock::now(), original) == Availability::Ready);
        QpDebit another, skipped;
        REQUIRE(cm.ConsumeQPInflight(load, b, 1, Clock::now(), another) == Availability::Ready);
        const PathRequest request{10, Command::KeepAlive, probe};
        REQUIRE(cm.HasAvailableConnection(request) == Availability::StaleProbe);
        REQUIRE(cm.ConsumeQPInflight(request, original, 1, Clock::now(), skipped) == Availability::StaleProbe);
        const auto sent = Clock::now();
        cm.RecordSend(a.id, sent);
        cm.RecordSend(b.id, sent);
        cm.RecordSend(b.id, sent - 1ms);
        cm.ReleaseQPInflight(std::move(another));
        cm.ReleaseQPInflight(std::move(busy));
        REQUIRE(cm.GetQPState(b.id, state).ok() && state.lastSendTime == sent);
        const auto edge = sent + cfg.keepAliveInterval;
        REQUIRE(cm.CheckProbe(probe, edge, original) == Availability::StaleProbe);
        const auto later = edge + 1ms;
        REQUIRE(cm.CheckProbe(probe, later, original) == Availability::Ready);
        REQUIRE(cm.ConsumeQPInflight(request, original, 1, later, skipped) == Availability::Ready);
        REQUIRE(cm.CheckProbe(probe, later, original) == Availability::StaleProbe);
        cm.RecordSend(b.id, later);
        cm.ReleaseQPInflight(std::move(skipped));
        REQUIRE(cm.CheckProbe(probe, later, original) == Availability::StaleProbe);
        REQUIRE(cm.StopProbes().ok());
        REQUIRE(cm.CheckProbe(probe, later + 200ms, original) == Availability::StaleProbe);
    }
    REQUIRE(cm.Stop().ok() && d.created == d.deleted);
    return true;
}

bool EndpointChanges()
{
    ProviderDouble d;
    IngressDouble t;
    ConnectionManager cm(d, t);
    d.holdExtraEndpoint = true;
    REQUIRE(cm.Start(Config()).ok() && cm.NotifyViewUpdate(View(1)).ok());
    auto added = std::make_shared<Snapshot>(*View(2));
    auto& endpoints = added->view.nodeViews.at(10).endpoints;
    endpoints.emplace_back();
    endpoints.back().ip = "10.0.0.4";
    REQUIRE(cm.NotifyViewUpdate(added).ok());
    // The old primary is still a member, so there is no need to wait for the new one.
    SnapshotRef current;
    REQUIRE(cm.GetSnapshot(kInvalidEpoch, current).ok() && current == added);
    REQUIRE(Eventually([&] { return d.creatingExtra.load(); }));
    REQUIRE(cm.NotifyViewUpdate(View(3)).ok());
    REQUIRE(cm.GetSnapshot(kInvalidEpoch, current).ok() && current->globalEpoch == 3);
    {
        std::lock_guard<std::mutex> hold(d.lock);
        d.holdExtraEndpoint = false;
        d.handshake.notify_all();
    }
    REQUIRE(Eventually([&] { return d.created == 2 && d.deleted == 1; }));
    ConnectionChoice old{}, replacement{};
    SelectedPath q{};
    QpDebit outstanding;
    REQUIRE(cm.SelectConnection(load, old) == Availability::Ready);
    REQUIRE(cm.SelectQP(old, 2, q) == Availability::Ready);
    REQUIRE(cm.ConsumeQPInflight(load, q, 2, Clock::now(), outstanding) == Availability::Ready);
    const auto original = old.id;
    q = {};
    old = {};
    auto changed = std::make_shared<Snapshot>(*View(4));
    changed->view.nodeViews.at(10).endpoints.front().ip = "10.0.0.5";
    REQUIRE(cm.NotifyViewUpdate(changed).ok());
    REQUIRE(Eventually([&] {
        return cm.GetSnapshot(kInvalidEpoch, current).ok() && current == changed &&
               cm.SelectConnection(load, replacement) == Availability::Ready;
    }));
    REQUIRE(replacement.id != original && d.Alive(original));
    NodeId node{};
    REQUIRE(cm.GetNodeId(original, node).ok() && node == 10);
    cm.ReleaseQPInflight(std::move(outstanding));
    REQUIRE(Eventually([&] { return cm.GetNodeId(original, node).code == StatusCode::NOT_FOUND; }));
    REQUIRE(!d.Alive(original) && d.Alive(replacement.id));
    replacement = {};
    REQUIRE(cm.Stop().ok() && d.created == 3 && d.deleted == 3);
    return true;
}

bool Balance()
{
    ProviderDouble d;
    IngressDouble t;
    ConnectionManager cm(d, t);
    auto cfg = Config();
    cfg.sources[1].role = SourceRole::Primary;
    REQUIRE(cm.Start(cfg).ok() && cm.NotifyViewUpdate(View(1)).ok());
    REQUIRE(Eventually([&] { return d.created == 2; }));
    {
        ConnectionChoice first{}, second{};
        REQUIRE(cm.SelectConnection(load, first) == Availability::Ready);
        SelectedPath q{};
        REQUIRE(cm.SelectQP(first, 4, q) == Availability::Ready);
        QpDebit busy;
        REQUIRE(cm.ConsumeQPInflight(load, q, 1, Clock::now(), busy) == Availability::Ready);
        REQUIRE(Eventually([&] {
            return cm.SelectConnection(load, second) == Availability::Ready && first.id != second.id;
        }));
        // First has 11 data + 2 admin left. Second has 12 data + 0 admin.
        // Overall available capacity determines the preferred usable connection.
        ConnectionChoice admin{}, preferred{};
        SelectedPath control{};
        QpDebit full;
        REQUIRE(cm.SelectConnection(query, admin) == Availability::Ready && admin.id == second.id);
        REQUIRE(cm.SelectAdminQP(admin, control) == Availability::Ready);
        REQUIRE(cm.ConsumeQPInflight(query, control, 2, Clock::now(), full) == Availability::Ready);
        REQUIRE(cm.SelectConnection(load, preferred) == Availability::Ready && preferred.id == first.id);
        cm.ReleaseQPInflight(std::move(full));
        cm.ReleaseQPInflight(std::move(busy));
    }
    REQUIRE(cm.Stop().ok() && d.deleted == 2);
    return true;
}
}  // namespace

int main()
{
    if (!Publication() || !Preflight() || !EarlyFatal() || !Selection() || !Failure() ||
        !Probes() || !Balance() || !EndpointChanges()) { return 1; }
    std::cout << "C1 C2 C3 C4 C5 C6 + endpoint retirement PASS\n";
}
