// One node per KVNS suffices to test snapshot ownership. No hashing or production routing.
#include "kvclient/router.h"
#include "kvclient/view.h"

namespace kvclient {

struct RouterImpl {
    std::unordered_map<KvnsId, NodeId> first;
};

Router::Router() : impl_(std::make_unique<RouterImpl>()) {}
Router::~Router() = default;

Status Router::Build(const GlobalView& view, std::size_t, std::shared_ptr<const Router>& out)
{
    auto router = std::shared_ptr<Router>(new Router);
    for (const auto& [id, nodes] : view.kvnsViews) {
        if (!nodes.empty()) { router->impl_->first.emplace(id, nodes.front()); }
    }
    if (router->impl_->first.empty()) {
        return Status::Error(StatusCode::NOT_FOUND, "empty test view");
    }
    out = std::move(router);
    return Status::OK();
}

Status Router::RouteKeys(KvnsId id, Range<const ResolvedKey> keys, std::vector<NodeId>& out) const
{
    const auto it = impl_->first.find(id);
    if (it == impl_->first.end()) { return Status::Error(StatusCode::NOT_FOUND, "test KVNS missing"); }
    out.assign(keys.size, it->second);
    return Status::OK();
}

}  // namespace kvclient
