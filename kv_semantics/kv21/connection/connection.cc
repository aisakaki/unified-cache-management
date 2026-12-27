// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "detail.h"

#include <algorithm>
#include <limits>
#include <random>
#include <unordered_set>

namespace kv::v21 {
namespace {
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

Status Invalid(const char* reason) { return Status::Error(StatusCode::INVALID_ARGUMENT, reason); }
Status Stopped() { return Status::Error(StatusCode::NOT_INITIALIZED, "connection manager stopped"); }

constexpr auto LastId = std::numeric_limits<ConnectionId>::max();
bool ContainsQP(const PathLifetime& path, QpId id)
{
    return id < path.qpHandlers.size() && path.qpHandlers[id].id == id;
}

bool InstallNegotiation(PathLifetime& path, NegotiatedPath negotiation, std::size_t configured)
{
    if (!negotiation.mtuBytes || negotiation.qps.empty() || negotiation.qps.size() > 256) {
        return false;
    }
    std::vector<QPHandler> handlers;
    const auto now = Clock::now();
    bool admin = false;
    for (const auto& spec : negotiation.qps) {
        if (spec.id != handlers.size() || !spec.capacityIo ||
            (spec.admin && (admin || path.spec.target != Target::M900))) {
            return false;
        }
        if (spec.admin) { admin = true; }
        const auto capacity = std::min(configured, spec.capacityIo);
        handlers.push_back({spec.id, spec.admin, ChannelState::Active, capacity, capacity, 0, now});
    }
    if (admin && handlers.size() == 1) { return false; }
    path.negotiation = std::move(negotiation);
    path.qpHandlers = std::move(handlers);
    return true;
}

void Drain(QPHandler& q)
{
    q.channelState = q.availableInflightIO == q.capacity ? ChannelState::Failed
                                                         : ChannelState::Draining;
}

}  // namespace

bool PathLifetime::IsActive() const
{
    return connected && state == ConnectionState::Active && spec.source.role == SourceRole::Primary;
}

bool PathLifetime::NeedReconnect() const
{
    return state == ConnectionState::Failed ||
           (state == ConnectionState::Active &&
            std::none_of(qpHandlers.begin(), qpHandlers.end(), [](const auto& q) {
                return q.channelState == ChannelState::Active;
            }));
}

bool PathLifetime::Drained() const
{
    return std::all_of(qpHandlers.begin(), qpHandlers.end(), [](const auto& q) {
        return q.availableInflightIO == q.capacity;
    });
}

bool PathLifetime::UseAdmin(Command command) const
{
    if (command != Command::Exist && command != Command::Delete &&
        command != Command::GetCustomInfo) { return false; }
    return std::any_of(qpHandlers.begin(), qpHandlers.end(), [](const auto& q) {
        return q.isAdminQP;
    });
}

void PathLifetime::Retire()
{
    state = ConnectionState::Deleting;
    for (auto& q : qpHandlers) { Drain(q); }
}

ConnectionManager::ConnectionManager(Provider& provider, TransportIngress& transport)
    : state_(std::make_unique<State>(provider, transport)) {}
ConnectionManager::~ConnectionManager() { Stop(); }

Status ConnectionManager::Start(const ConnectionOptions& options)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lifecycle(s.lifecycle);
    std::unique_lock<std::mutex> lock(s.mutex);
    if (s.running || !s.paths.empty()) {
        return Status::Error(StatusCode::RESOURCE_BUSY, "CM active or draining");
    }
    if (!options.snapshotCapacity || !options.maxInflightIo || !options.dataQps ||
        std::none_of(options.sources.begin(), options.sources.end(), [](const auto& src) {
            return src.role == SourceRole::Primary;
        })) {
        return Invalid("missing primary or zero CM capacity");
    }
    for (std::size_t i = 0; i < options.sources.size(); ++i) {
        const auto& a = options.sources[i];
        for (std::size_t j = 0; j < i; ++j) {
            const auto& b = options.sources[j];
            if (a.endpoint.ip == b.endpoint.ip && a.gidIndex == b.gidIndex) {
                return Invalid("duplicate source IP + GID");
            }
        }
    }
    s.config = options;
    s.running = true;
    s.probesEnabled = options.keepAliveInterval > 0ms &&
                      options.keepAliveTimeout > options.keepAliveInterval;
    try {
        s.builders.reserve(2);
        for (int i = 0; i < 2; ++i) { s.builders.emplace_back(&State::BuilderLoop, &s); }
        s.publisher = std::thread(&State::PublicationLoop, &s);
        s.recovery = std::thread(&State::RecoveryLooper, &s);
        s.watcher = std::thread(&State::QPErrorWatcher, &s);
        if (s.probesEnabled) { s.keepAlive = std::thread(&State::KeepAliveLooper, &s); }
    } catch (...) {
        s.running = s.probesEnabled = false;
        s.wake.notify_all();
        lock.unlock();
        s.Join();
        return Status::Error(StatusCode::INTERNAL_ERROR, "CM thread startup");
    }
    return Status::OK();
}

void ConnectionManager::State::Join()
{
    if (keepAlive.joinable()) { keepAlive.join(); }
    if (watcher.joinable()) { watcher.join(); }
    if (publisher.joinable()) { publisher.join(); }
    if (recovery.joinable()) { recovery.join(); }
    for (auto& worker : builders) {
        if (worker.joinable()) { worker.join(); }
    }
    builders.clear();
}

Status ConnectionManager::StopProbes()
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lifecycle(s.lifecycle);
    {
        std::lock_guard<std::mutex> lock(s.mutex);
        s.probesEnabled = false;
        s.wake.notify_all();
    }
    if (s.keepAlive.joinable()) { s.keepAlive.join(); }
    return Status::OK();
}

Status ConnectionManager::Stop()
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lifecycle(s.lifecycle);
    {
        std::lock_guard<std::mutex> lock(s.mutex);
        s.running = s.probesEnabled = false;
        s.wake.notify_all();
    }
    s.Join();
    std::lock_guard<std::mutex> publications(s.publications);
    std::unique_lock<std::mutex> lock(s.mutex);
    s.connectionQueue.clear();
    s.reconnectionQueue.clear();
    s.connGroups.clear();
    s.pending.reset();
    s.latest.reset();
    s.snapshots.clear();
    Status result = Status::OK();
    for (auto it = s.paths.begin(); it != s.paths.end();) {
        auto& path = *it->second;
        path.Retire();
        if (!path.Drained() || it->second.use_count() != 1) {
            if (result.ok()) { result = Status::Error(StatusCode::RESOURCE_BUSY, "path pinned"); }
            ++it;
            continue;
        }
        if (path.connected) {
            lock.unlock();
            auto status = s.provider.DeleteConnection(path.spec.id);
            lock.lock();
            if (!status.ok()) {
                result = status;
                ++it;
                continue;
            }
        }
        it = s.paths.erase(it);
    }
    return result;
}

Status ConnectionManager::GetSnapshot(std::uint64_t epoch, SnapshotRef& out) const
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    if (!s.running) { return Stopped(); }
    auto it = std::find_if(s.snapshots.begin(), s.snapshots.end(), [&](const auto& ptr) {
        return epoch == kInvalidEpoch ? ptr == s.latest : epoch == ptr->globalEpoch;
    });
    if (it == s.snapshots.end()) {
        return Status::Error(StatusCode::NOT_FOUND, "snapshot unavailable");
    }
    out = *it;
    s.snapshots.splice(s.snapshots.begin(), s.snapshots, it);
    return Status::OK();
}

void ConnectionManager::State::CheckPublication(PublishRound& round, TimePoint now)
{
    if (round.published) { return; }
    if (round.firstSubmission && now < *round.firstSubmission + 1s) {
        for (const auto id : round.affected) {
            const auto& paths = connGroups.at(id).connections;
            if (std::none_of(paths.begin(), paths.end(), [](const auto& p) { return p->IsActive(); })) {
                return;
            }
        }
    }
    const auto epoch = round.candidate->globalEpoch;
    snapshots.remove_if([&](const auto& old) { return old->globalEpoch == epoch; });
    latest = round.candidate;
    snapshots.push_front(latest);
    while (snapshots.size() > config.snapshotCapacity) { snapshots.pop_back(); }
    round.published = true;
}

void ConnectionManager::State::PublicationLoop()
{
    std::unique_lock<std::mutex> lock(mutex);
    while (running) {
        wake.wait(lock, [&] { return !running || pending.has_value(); });
        if (!running) { break; }
        CheckPublication(*pending, Clock::now());
        if (pending->published) {
            pending.reset();
            wake.notify_all();
        } else {
            const auto deadline = *pending->firstSubmission + 1s;
            wake.wait_until(lock, deadline);
        }
    }
}

std::shared_ptr<PathLifetime> ConnectionManager::State::AddConnection(ConnectionSpec spec)
{
    spec.id = static_cast<ConnectionId>(nextId++);
    auto path = std::make_shared<PathLifetime>();
    path->spec = std::move(spec);
    paths.emplace(path->spec.id, path);
    if (path->spec.source.role == SourceRole::Standby) {
        path->state = ConnectionState::Standby;
    } else {
        connectionQueue.push_back({path->spec.node, path, 0, Clock::now()});
    }
    return path;
}

Status ConnectionManager::State::PlanUpdate(const SnapshotRef& candidate, SnapshotDiff& diff,
                                              std::vector<Plan>& plans) const
{
    if (!candidate) { return Invalid("empty snapshot"); }
    for (const auto& item : candidate->view.nodeViews) {
        if (item.second.nodeId != item.first || item.second.endpoints.empty()) {
            return Invalid("invalid node identity or missing endpoint");
        }
    }
    if (!running) { return Stopped(); }
    if (latest && latest->globalEpoch == candidate->globalEpoch) { return Status::OK(); }
    if (latest) {
        auto status = candidate->Compare(*latest, diff);
        if (!status.ok()) { return status; }
    } else {
        for (const auto& item : candidate->view.nodeViews) { diff.addViews.push_back(item.second); }
    }
    // Plan all additions before retiring any existing paths. Never reuse a 16-bit
    // ID after reconnect, because provider error events contain only numeric IDs.
    std::size_t count = 0;
    auto plan = [&](const NodeView& node) {
        Plan p{{node.nodeId, node.nodeType, {}}, {}};
        auto found = connGroups.find(node.nodeId);
        for (std::size_t i = 0; i < node.endpoints.size(); ++i) {
            const auto& dst = node.endpoints[i];
            for (std::size_t j = 0; j < i; ++j) {
                if (SameEndpoint(node.endpoints[j], dst)) { return false; }
            }
            for (const auto& src : config.sources) {
                std::shared_ptr<PathLifetime> keep;
                if (found != connGroups.end() && found->second.nodeType == node.nodeType) {
                    for (const auto& path : found->second.connections) {
                        const auto& old = path->spec;
                        if (path->state != ConnectionState::Deleting && old.source.role == src.role &&
                            old.source.gidIndex == src.gidIndex && SameEndpoint(old.source.endpoint, src.endpoint) &&
                            SameEndpoint(old.destination, dst)) {
                            keep = path;
                            break;
                        }
                    }
                }
                if (keep) { p.group.connections.push_back(keep); }
                else {
                    p.additions.push_back({0, node.nodeId, node.nodeType, src, dst});
                    ++count;
                }
            }
        }
        plans.push_back(std::move(p));
        return true;
    };
    for (const auto& node : diff.addViews) {
        if (!plan(node)) { return Invalid("duplicate endpoint"); }
    }
    for (const auto& node : diff.updateViews) {
        if (!plan(node)) { return Invalid("duplicate endpoint"); }
    }
    if (nextId + count > static_cast<std::size_t>(LastId) + 1) {
        return Status::Error(StatusCode::RESOURCE_BUSY, "connection ID space exhausted");
    }
    return Status::OK();
}

Status ConnectionManager::ValidateViewUpdate(SnapshotRef candidate) const
{
    auto& s = *state_;
    std::lock_guard<std::mutex> update(s.publications);
    std::unique_lock<std::mutex> lock(s.mutex);
    s.wake.wait(lock, [&] { return !s.running || !s.pending; });
    if (candidate && s.latest && s.latest->globalEpoch == candidate->globalEpoch) {
        return Invalid("duplicate epoch");
    }
    SnapshotDiff diff;
    std::vector<State::Plan> plans;
    return s.PlanUpdate(candidate, diff, plans);
}

Status ConnectionManager::NotifyViewUpdate(SnapshotRef candidate)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> update(s.publications);
    std::unique_lock<std::mutex> lock(s.mutex);
    // Serialize changes against the last published view, never against an unready candidate.
    s.wake.wait(lock, [&] { return !s.running || !s.pending; });
    SnapshotDiff diff;
    std::vector<State::Plan> plans;
    auto status = s.PlanUpdate(candidate, diff, plans);
    if (!status.ok()) { return status; }
    if (s.latest && s.latest->globalEpoch == candidate->globalEpoch) { return Status::OK(); }
    for (auto id : diff.deleteNodeIds) {
        auto group = s.connGroups.find(id);
        if (group == s.connGroups.end()) { continue; }
        for (auto& path : group->second.connections) { path->Retire(); }
    }
    State::PublishRound round{std::move(candidate), {}, {}, false};
    for (auto& p : plans) {
        auto& group = s.connGroups[p.group.nodeId];
        auto& retained = p.group.connections;
        for (const auto& path : group.connections) {
            if (std::find(retained.begin(), retained.end(), path) == retained.end()) {
                path->Retire();
                retained.push_back(path);  // RecoveryLooper removes it after disconnect.
            }
        }
        round.affected.push_back(p.group.nodeId);
        for (auto& spec : p.additions) {
            if (spec.source.role == SourceRole::Primary) {
                if (!round.firstSubmission) { round.firstSubmission = Clock::now(); }
            }
            retained.push_back(s.AddConnection(std::move(spec)));
        }
        group = std::move(p.group);
    }
    s.CheckPublication(round, Clock::now());
    if (!round.published) { s.pending.emplace(std::move(round)); }
    s.wake.notify_all();
    // Startup needs a published snapshot. Subsequent builds leave the previous
    // version readable while the publisher waits for readiness or the deadline.
    if (!s.latest) { s.wake.wait(lock, [&] { return !s.running || !s.pending; }); }
    if (!s.running) { return Status::Error(StatusCode::CANCELED, "CM stopped before publication"); }
    return Status::OK();
}

void ConnectionManager::State::BuilderLoop()
{
    std::unique_lock<std::mutex> lock(mutex);
    while (running) {
        auto ready = std::find_if(reconnectionQueue.begin(), reconnectionQueue.end(),
                                  [](const auto& t) { return t.due <= Clock::now(); });
        if (connectionQueue.empty() && ready == reconnectionQueue.end()) {
            if (reconnectionQueue.empty()) { wake.wait(lock); }
            else {
                const auto next = std::min_element(reconnectionQueue.begin(), reconnectionQueue.end(),
                    [](const auto& a, const auto& b) { return a.due < b.due; })->due;
                wake.wait_until(lock, next);
            }
            continue;
        }
        ConnectionTask task;
        if (!connectionQueue.empty()) {
            task = std::move(connectionQueue.front());
            connectionQueue.pop_front();
        } else {
            task = std::move(*ready);
            reconnectionQueue.erase(ready);
        }
        if (task.target->state == ConnectionState::Deleting) { continue; }
        task.target->state = ConnectionState::Connecting;
        task.target->earlyFailures.reset();
        lock.unlock();
        RunConnectionTask(std::move(task));
        lock.lock();
    }
}

void ConnectionManager::State::RunConnectionTask(ConnectionTask task)
{
    auto& path = *task.target;
    NegotiatedPath negotiation{};
    auto status = provider.CreateConnection(path.spec, negotiation);
    std::lock_guard<std::mutex> lock(mutex);
    path.connected = status.ok();
    if (path.state == ConnectionState::Deleting || !running) {
        // If a deleted endpoint connected late, the reaper owns the provider handle.
        return;
    } else if (!status.ok()) {
        path.state = ConnectionState::Failed;
        const auto& retry = config.reconnectDelays;
        const auto delay = retry.empty() ? 1s : retry[std::min(task.backoffStep, retry.size() - 1)];
        ++task.backoffStep;
        task.due = Clock::now() + std::max(delay, 1s);
        reconnectionQueue.push_back(std::move(task));
    } else if (!InstallNegotiation(path, std::move(negotiation), config.maxInflightIo)) {
        // An invalid successful handshake still owns a handle. Do not publish
        // an unusable path or spin synchronously on the same invalid reply.
        path.state = ConnectionState::Failed;
    } else {
        // Replay events while still under the publication/selection mutex.
        // A failed QP must not become selectable, even briefly.
        for (auto& qp : path.qpHandlers) {
            if (path.earlyFailures.test(qp.id)) { Drain(qp); }
        }
        path.state = ConnectionState::Active;
        if (path.NeedReconnect()) { path.state = ConnectionState::Failed; }
    }
    wake.notify_all();
}

void ConnectionManager::State::RecoveryLooper()
{
    std::unique_lock<std::mutex> lock(mutex);
    while (running) {
        if (wake.wait_for(lock, 1s, [&] { return !running; })) { break; }
        std::vector<ConnectionId> disconnect;
        for (auto& record : paths) {
            auto& path = *record.second;
            // A failed initial handshake has no provider resource. It is already
            // queued with backoff; this loop must not enqueue it a second time.
            const bool retired = path.state == ConnectionState::Deleting;
            if (!path.connected || (!retired && !path.NeedReconnect())) { continue; }
            // Only the path table and connection group may still own the path.
            if (!path.Drained() || record.second.use_count() != 2) { continue; }
            if (!retired) { path.state = ConnectionState::Failed; }
            disconnect.push_back(record.first);
        }
        for (auto id : disconnect) {
            lock.unlock();
            auto status = provider.DeleteConnection(id);
            lock.lock();
            auto& record = paths.at(id);
            if (!status.ok()) { continue; }
            record->connected = false;
            // Recheck the desired endpoint after calling out without a lock.
            auto group = connGroups.find(record->spec.node);
            if (running && record->state != ConnectionState::Deleting &&
                group != connGroups.end() && nextId <= LastId) {
                auto& connections = group->second.connections;
                auto pos = std::find(connections.begin(), connections.end(), record);
                if (pos != connections.end()) {
                    auto spec = record->spec;
                    record->Retire();
                    *pos = AddConnection(std::move(spec));
                    wake.notify_all();
                }
            }
        }
        // Removed endpoints must not remain pinned throughout the retry interval.
        reconnectionQueue.erase(std::remove_if(reconnectionQueue.begin(), reconnectionQueue.end(),
            [](const auto& t) { return t.target->state == ConnectionState::Deleting; }),
            reconnectionQueue.end());
        for (auto it = connGroups.begin(); it != connGroups.end();) {
            auto& group = it->second.connections;
            group.erase(std::remove_if(group.begin(), group.end(), [](const auto& path) {
                return path->state == ConnectionState::Deleting && !path->connected &&
                       path->Drained() && path.use_count() == 2;
            }), group.end());
            if (group.empty()) { it = connGroups.erase(it); }
            else { ++it; }
        }
        for (auto it = paths.begin(); it != paths.end();) {
            const auto& path = *it->second;
            if (path.state == ConnectionState::Deleting && !path.connected && path.Drained() &&
                it->second.use_count() == 1) {
                it = paths.erase(it);
            } else { ++it; }
        }
    }
}

QPHandler* ConnectionManager::State::Find(PathId id)
{
    auto it = paths.find(id.connId);
    if (it == paths.end() || !ContainsQP(*it->second, id.qpId)) { return nullptr; }
    return &it->second->qpHandlers[id.qpId];
}

Status ConnectionManager::State::ChangeState(PathId id, ChannelState state)
{
    auto* qp = Find(id);
    if (!qp) { return Status::Error(StatusCode::NOT_FOUND, "QP missing"); }
    auto& path = *paths.at(id.connId);
    if (state == ChannelState::Active) {
        if (!path.IsActive() || qp->channelState == ChannelState::Draining) {
            return Invalid("cannot activate retiring QP");
        }
        if (qp->channelState != state) { qp->lastSendTime = Clock::now(); }
        qp->channelState = state;
    } else {
        Drain(*qp);
    }
    return Status::OK();
}

void ConnectionManager::State::QPErrorWatcher()
{
    std::unique_lock<std::mutex> lock(mutex);
    while (running) {
        QpEvent event{};
        lock.unlock();
        auto status = provider.PollQPEvent(event);
        lock.lock();
        if (!running) { break; }
        if (!status.ok()) {
            wake.wait_for(lock, 5ms, [&] { return !running; });
            continue;
        }
        auto path = paths.find(event.path.connId);
        if (path != paths.end() && path->second->state == ConnectionState::Connecting) {
            path->second->earlyFailures.set(event.path.qpId);
        } else {
            ChangeState(event.path, ChannelState::Draining);
        }
    }
}

Status ConnectionManager::GetNodeId(ConnectionId id, NodeId& out) const
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    const auto it = s.paths.find(id);
    if (it == s.paths.end()) { return Status::Error(StatusCode::NOT_FOUND, "connection missing"); }
    // A pinned, retiring path must still resolve its original node for settlement.
    out = it->second->spec.node;
    return Status::OK();
}

void ConnectionManager::RecordSend(PathId id, TimePoint when) noexcept
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    if (auto* qp = s.Find(id)) { qp->lastSendTime = std::max(when, qp->lastSendTime); }
}

Status ConnectionManager::GetQPState(PathId id, QpState& out) const
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    auto* q = s.Find(id);
    if (!q) { return Status::Error(StatusCode::NOT_FOUND, "QP missing"); }
    const auto& path = *s.paths.at(id.connId);
    const auto active = path.IsActive() && q->channelState == ChannelState::Active;
    out = {path.state, q->channelState, active ? q->availableInflightIO : 0,
           q->capacity - q->availableInflightIO, q->lastSendTime};
    return Status::OK();
}

Status ConnectionManager::UpdateQPState(PathId id, ChannelState state)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    if (!s.running) { return Stopped(); }
    return s.ChangeState(id, state);
}

std::size_t ConnectionManager::GetAvailableInflight(ConnectionId id, std::optional<QpId> qp) const
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    auto path = s.paths.find(id);
    if (!s.running || path == s.paths.end() || !path->second->IsActive()) { return 0; }
    std::size_t total = 0;
    for (const auto& q : path->second->qpHandlers) {
        if ((!qp || *qp == q.id) && q.channelState == ChannelState::Active) {
            total += q.availableInflightIO;
        }
    }
    return total;
}

bool ConnectionManager::State::ProbeEligible(PathLifetime& path, QPHandler& q, TimePoint now) const
{
    return probesEnabled && path.IsActive() && q.channelState == ChannelState::Active &&
           q.availableInflightIO == q.capacity && now >= q.lastSendTime &&
           now - q.lastSendTime > config.keepAliveInterval;
}

void ConnectionManager::State::KeepAliveLooper()
{
    std::unique_lock<std::mutex> lock(mutex);
    while (running && probesEnabled) {
        if (wake.wait_for(lock, config.keepAliveInterval, [&] { return !running || !probesEnabled; })) {
            break;
        }
        auto now = Clock::now();
        TaskRef task;
        std::vector<EnqueueOutcome> outcomes;
        for (const auto& entry : paths) {
            auto& path = *entry.second;
            for (auto& qp : path.qpHandlers) {
                if (!ProbeEligible(path, qp, now)) { continue; }
                if (!task) {
                    task = std::make_shared<Task>();
                    task->request.command = Command::KeepAlive;
                }
                auto sub = std::make_unique<SubTask>();
                sub->nodeId = path.spec.node;
                sub->keepAlive = Probe{sub->nodeId, {entry.first, qp.id}};
                outcomes.push_back({task->subTasks.size()});
                task->subTasks.push_back(std::move(sub));
            }
        }
        if (!task) { continue; }
        lock.unlock();
        // Rejected references are released on return. Accepted queue entries pin
        // the task. No business TaskId and no synthetic client completion.
        transport.AddSubTasks(task, {outcomes.data(), outcomes.size()});
        task.reset();
        lock.lock();
    }
}

Availability ConnectionManager::HasAvailableConnection(const PathRequest& request) const
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    if (request.probe || request.command == Command::KeepAlive) {
        if (!s.running || request.command != Command::KeepAlive || !request.probe ||
            request.node != request.probe->node) { return Availability::StaleProbe; }
        const auto target = request.probe->target;
        auto* q = s.Find(target);
        if (!q) { return Availability::StaleProbe; }
        auto& path = *s.paths.at(target.connId);
        return path.spec.node == request.node && s.ProbeEligible(path, *q, Clock::now())
               ? Availability::Ready : Availability::StaleProbe;
    }
    return s.ChooseConnection(request, nullptr);
}

Availability ConnectionManager::SelectConnection(const PathRequest& request, ConnectionChoice& out)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    return s.ChooseConnection(request, &out);
}

Availability ConnectionManager::State::ChooseConnection(const PathRequest& request,
                                                          ConnectionChoice* out) const
{
    const auto group = connGroups.find(request.node);
    if (!running || request.probe || request.command == Command::KeepAlive ||
        group == connGroups.end() || group->second.connections.empty()) {
        return Availability::NoPath;
    }
    const auto& connections = group->second.connections;
    std::size_t i = 0;
    if (out) {
        static thread_local std::mt19937 engine{std::random_device{}()};
        i = std::uniform_int_distribution<std::size_t>(0, connections.size() - 1)(engine);
    }
    std::size_t most = 0;
    bool hasClass = false;
    for (std::size_t checked = 0; checked < connections.size(); ++checked) {
        const auto& path = connections[i];
        i = (i + 1) % connections.size();
        if (!path->IsActive()) { continue; }
        const bool admin = path->UseAdmin(request.command);
        std::size_t total = 0;
        bool eligible = false;
        for (const auto& qp : path->qpHandlers) {
            if (qp.channelState != ChannelState::Active) { continue; }
            total += qp.availableInflightIO;
            if (qp.isAdminQP == admin) {
                hasClass = true;
                if (qp.availableInflightIO) { eligible = true; }
            }
        }
        // Score total active capacity only among paths usable by this command.
        if (!eligible) { continue; }
        if (!out) { return Availability::Ready; }
        if (total > most) {
            most = total;
            *out = {path, path->spec.id, request.command, admin};
        }
    }
    if (most) { return Availability::Ready; }
    return hasClass ? Availability::NoCredit : Availability::NoPath;
}

Availability ConnectionManager::State::Describe(const ConnectionChoice& choice, const QPHandler& q,
                                                  SelectedPath& out) const
{
    const auto& negotiation = choice.pin->negotiation;
    if (q.channelState != ChannelState::Active) { return Availability::NoPath; }
    if (!q.availableInflightIO) { return Availability::NoCredit; }
    std::size_t limit = 1;
    if (choice.command != Command::KeepAlive) {
        auto it = negotiation.maxIo.find(choice.command);
        if (it == negotiation.maxIo.end() || it->second == 0) { return Availability::NoPath; }
        limit = it->second;
    }
    out = {choice, {choice.id, q.id}, limit, negotiation.mtuBytes, q.availableInflightIO,
           negotiation.nic, negotiation.protectionDomain};
    return Availability::Ready;
}

Availability ConnectionManager::SelectQP(const ConnectionChoice& choice, std::size_t batchIo,
                                          SelectedPath& out)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    auto path = s.paths.find(choice.id);
    if (!s.running || choice.useAdmin || !batchIo || path == s.paths.end() ||
        path->second != choice.pin || !choice.pin->IsActive()) {
        return Availability::NoPath;
    }
    auto& conn = *path->second;
    const auto count = conn.qpHandlers.size();
    const QPHandler* best = nullptr;
    for (std::size_t offset = 0; offset < count; ++offset) {
        const auto& q = conn.qpHandlers[(conn.nextDataQP + offset) % count];
        if (q.isAdminQP || q.channelState != ChannelState::Active) { continue; }
        if (!best || q.availableInflightIO > best->availableInflightIO) { best = &q; }
        if (q.availableInflightIO >= batchIo) { break; }
    }
    if (!best) { return Availability::NoPath; }
    auto status = s.Describe(choice, *best, out);
    if (status == Availability::Ready) { conn.nextDataQP = (best->id + 1U) % count; }
    return status;
}

Availability ConnectionManager::SelectAdminQP(const ConnectionChoice& choice, SelectedPath& out)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    auto path = s.paths.find(choice.id);
    if (!s.running || !choice.useAdmin || path == s.paths.end() ||
        path->second != choice.pin || !choice.pin->IsActive()) {
        return Availability::NoPath;
    }
    for (const auto& q : choice.pin->qpHandlers) {
        if (q.isAdminQP) { return s.Describe(choice, q, out); }
    }
    return Availability::NoPath;
}

Availability ConnectionManager::CheckProbe(const Probe& probe, TimePoint now, SelectedPath& out)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    auto* q = s.Find(probe.target);
    if (!s.running || !q) { return Availability::StaleProbe; }
    const auto& path = s.paths.at(probe.target.connId);
    if (path->spec.node != probe.node || !s.ProbeEligible(*path, *q, now)) {
        return Availability::StaleProbe;
    }
    return s.Describe({path, path->spec.id, Command::KeepAlive, q->isAdminQP}, *q, out);
}

Availability ConnectionManager::ConsumeQPInflight(const PathRequest& request,
                                                   const SelectedPath& selected, std::size_t n,
                                                   TimePoint now, QpDebit& out)
{
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    const bool probe = request.command == Command::KeepAlive;
    const auto unavailable = probe ? Availability::StaleProbe : Availability::NoPath;
    const auto id = selected.id;
    auto* q = s.Find(id);
    if (!s.running || !q || !n || out.pin || selected.connection.id != id.connId ||
        selected.connection.command != request.command || probe != request.probe.has_value()) {
        return unavailable;
    }
    auto& path = s.paths.at(id.connId);
    if (path != selected.connection.pin || path->spec.node != request.node ||
        !path->IsActive() || q->channelState != ChannelState::Active) {
        return unavailable;
    }
    if (probe) {
        const auto& target = *request.probe;
        if (target.node != request.node || target.target.connId != id.connId ||
            target.target.qpId != id.qpId || n != 1 || !s.ProbeEligible(*path, *q, now)) {
            return Availability::StaleProbe;
        }
    } else if (q->isAdminQP != path->UseAdmin(request.command)) {
        return Availability::NoPath;
    }
    if (q->availableInflightIO < n) { return Availability::NoCredit; }
    q->availableInflightIO -= n;
    q->unsignalWQENum = (q->unsignalWQENum + 1) % 128;
    out.path = id;
    out.ioNum = n;
    out.signaled = q->unsignalWQENum == 0;
    out.pin = path;
    return Availability::Ready;
}

void ConnectionManager::ReleaseQPInflight(QpDebit original) noexcept
{
    if (!original.pin || !original.ioNum) { return; }
    auto& s = *state_;
    std::lock_guard<std::mutex> lock(s.mutex);
    auto* q = s.Find(original.path);
    if (!q || s.paths.at(original.path.connId) != original.pin ||
        original.ioNum > q->capacity - q->availableInflightIO) { return; }
    q->availableInflightIO += original.ioNum;
    if (q->channelState == ChannelState::Draining && q->availableInflightIO == q->capacity) {
        q->channelState = ChannelState::Failed;
    }
}

}  // namespace kv::v21
