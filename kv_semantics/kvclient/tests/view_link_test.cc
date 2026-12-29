#include "kvclient/router.h"
#include "view/view_manager_impl.h"

using namespace kvclient;

// Changing the shared membership must not change an older snapshot's Router.
int main()
{
    LocalViewExchange local;
    LocalViewExchange other;
    ViewManagerImpl view{&local, {}, {}, {}, {}};
    SharedView input{};
    Snapshot old{};
    if (view.local->Read(input).code != StatusCode::NOT_FOUND) { return 1; }
    if (Router::Build(input.view, 64, old.router).code != StatusCode::NOT_FOUND) { return 2; }

    input.globalEpoch = 10;
    input.view.kvnsViews[3] = {7};
    if (!view.local->Publish(input).ok()) { return 3; }
    input.view.kvnsViews.clear();
    if (!local.Read(input).ok() || input.globalEpoch != 10 || !Router::Build(input.view, 64, old.router).ok()) {
        return 4;
    }
    if (other.Read(input).code != StatusCode::NOT_FOUND) { return 5; }

    Snapshot next{};
    input.view.kvnsViews[3] = {11};
    if (!Router::Build(input.view, 64, next.router).ok()) { return 6; }
    ResolvedKey keys[2]{};
    std::vector<NodeId> nodes;
    if (!old.router->RouteKeys(3, {keys, 2}, nodes).ok() || nodes != std::vector<NodeId>{7, 7}) { return 7; }
    if (!next.router->RouteKeys(3, {keys, 2}, nodes).ok() || nodes != std::vector<NodeId>{11, 11}) { return 8; }
    return next.router->RouteKeys(99, {keys, 2}, nodes).code == StatusCode::NOT_FOUND ? 0 : 9;
}
