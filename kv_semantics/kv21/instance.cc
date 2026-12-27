#include "instance.h"
#include "kv21/names.h"
#include <stdexcept>
#include <thread>

namespace kv::v21 {
namespace {
Provider& Require(const std::unique_ptr<Provider>& p)
{
    if (!p) throw std::invalid_argument("explicit provider required");
    return *p;
}
Status Invalid(const char* message) { return Status::Error(StatusCode::INVALID_ARGUMENT,message); }
}

Instance::Instance(std::unique_ptr<Provider> p, std::unique_ptr<LocalViewExchange> exchange,
                   ReferenceOptions opts)
    : options_(std::move(opts)), provider_(std::move(p)), exchange_(std::move(exchange)),
      buffers_(Require(provider_)), connections_(*provider_,transport_),
      responses_(connections_,buffers_,transport_,*provider_), views_(routes_,exchange_.get()),
      scheduler_(*this,connections_,transport_,*provider_)
{}
Instance::~Instance()
{
    while (scheduler_.Shutdown().code == StatusCode::RESOURCE_BUSY)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
}
KvClient& Instance::Client() noexcept { return scheduler_; }
Status Instance::GetSnapshotForTest(std::uint64_t epoch, SnapshotRef& out) const
{
    return connections_.GetSnapshot(epoch,out);
}
Status Instance::PublishForTest(GlobalView view, GlobalEpoch epoch)
{
    std::lock_guard<std::mutex> guard(publication_);
    if (stage_ != 7) return Invalid("not running");
    SnapshotRef previous;
    if (connections_.GetSnapshot(epoch,previous).ok()) return Invalid("duplicate epoch");
    for (const auto& entry : view.nodeViews) {
        if (entry.first != entry.second.nodeId || entry.second.endpoints.empty())
            return Invalid("bad view member");
    }
    auto candidate = std::make_shared<Snapshot>();
    candidate->globalEpoch = epoch;
    candidate->view = std::move(view);
    auto status = routes_.Build(candidate->view,options_.virtualNodes,candidate->router);
    if (status.ok()) status = connections_.ValidateViewUpdate(candidate);
    if (status.ok()) status = transport_.NotifyViewUpdate(candidate);
    if (status.ok()) status = connections_.NotifyViewUpdate(candidate);
    return status;
}

Status Instance::Start(const KvClientConfig& cfg, SchedulerEvents& events)
{
    if (stage_ || !options_.scanners || (!options_.view &&
        (cfg.transportConfigs.empty() || !options_.virtualNodes || options_.namespaces.empty()))) {
        return Invalid("invalid instance options");
    }
    auto& limits = options_.limits;
    auto& links = options_.links;
    if (links.sources.empty()) {
        SourceEndpoint primary{};
        primary.endpoint.ip = "127.0.0.1";
        primary.role = SourceRole::Primary;
        links.sources.push_back(primary);
    }
    if (!links.dataQps) links.dataQps = 2;
    if (!links.maxInflightIo) links.maxInflightIo = 256;
    if (!links.snapshotCapacity) links.snapshotCapacity = 4;
    if (links.reconnectDelays.empty())
        for (int delay : {5,10,30,60}) links.reconnectDelays.emplace_back(delay);
    ViewConfig view{};
    if (options_.view) {
        view = *options_.view;
        options_.virtualNodes = view.virtualNodes;
    } else {
        view.mode = ViewMode::Static;
        view.role = ViewRole::Master;
        view.virtualNodes = options_.virtualNodes;
        for (auto& transport : cfg.transportConfigs) {
            if (transport.endpoints.empty() || view.staticView.nodeViews.count(transport.nodeId))
                return Invalid("empty endpoint or duplicate node");
            NodeView node{};
            node.nodeId = node.localId = transport.nodeId;
            node.nodeType = Target::M900;
            node.endpoints = transport.endpoints;
            view.staticView.nodeViews.emplace(node.nodeId,node);
            for (const auto& name : options_.namespaces)
                view.staticView.kvnsViews[NamespaceId(name)].push_back(node.nodeId);
        }
    }
    auto unwind = [&](Status error) {
        auto cleanup = Stop();
        return cleanup.ok() ? error : cleanup;
    };
    try {
        auto status = provider_->Init(limits,links);
        if (!status.ok()) return status;
        stage_ = 1;
        status = buffers_.Init(limits);
        if (!status.ok()) return unwind(status);
        stage_ = 2;
        status = provider_->Start(buffers_.Layout());
        if (!status.ok()) return unwind(status);
        stage_ = 3;
        // Allocate the completion table before a Worker can bind its first slot.
        status = responses_.Start(options_.scanners);
        if (!status.ok()) return unwind(status);
        stage_ = 4;
        std::vector<std::unique_ptr<BatchSender>> senders;
        senders.reserve(buffers_.Layout().rings.size());
        for (const auto& ring : buffers_.Layout().rings) {
            senders.push_back(std::make_unique<SendPipeline>(
                ring.worker, limits, connections_, buffers_, responses_, *provider_, transport_));
        }
        status = transport_.Start(limits, events, std::move(senders));
        if (!status.ok()) return unwind(status);
        stage_ = 5;
        status = connections_.Start(links);
        if (!status.ok()) return unwind(status);
        stage_ = 6;
        status = views_.Init(view);
        if (status.ok()) status = views_.RegisterViewUpdateListener(transport_);
        if (status.ok()) status = views_.RegisterViewUpdateListener(connections_);
        if (!status.ok()) return unwind(status);
        stage_ = 7;
        status = views_.Start();
        if (!status.ok()) return unwind(status);
        SnapshotRef initial;
        status = connections_.GetSnapshot(kInvalidEpoch,initial);
        if (!status.ok()) return unwind(status);
        return Status::OK();
    } catch (...) {
        return unwind(Status::Error(StatusCode::INTERNAL_ERROR,"startup exception"));
    }
}

Status Instance::Stop()
{
    std::lock_guard<std::mutex> guard(publication_);
    if (!stage_) return Status::OK();
    Status status;
    if (stage_ >= 7) {
        status = views_.Stop();
        if (!status.ok()) return status;
    }
    if (stage_ >= 6) {
        status = connections_.StopProbes();
        if (!status.ok()) return status;
    }
    if (stage_ >= 5) {
        // Keep response scanning and device emulation alive until Worker can release its pins.
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        do {
            status = transport_.Stop();
            if (status.code != StatusCode::RESOURCE_BUSY) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        } while (std::chrono::steady_clock::now() < deadline);
        if (!status.ok()) return status;
    }
    if (stage_ >= 4 && !(status = responses_.Stop()).ok()) return status;
    if (stage_ >= 6 && !(status = connections_.Stop()).ok()) return status;
    if (stage_ >= 3 && !(status = provider_->Quiesce()).ok()) return status;
    if (stage_ >= 2 && !(status = buffers_.Shutdown()).ok()) return status;
    if (!(status = provider_->Shutdown()).ok()) return status;
    stage_ = 0;
    return Status::OK();
}
}  // namespace kv::v21
