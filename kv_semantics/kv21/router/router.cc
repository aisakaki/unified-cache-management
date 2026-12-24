// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#include "detail.h"

#include <algorithm>
#include <limits>
#include <unordered_set>

#define XXH_INLINE_ALL
#include "../../src/common/third_party/xxhash/xxhash.h"

namespace kv::v21 {
namespace {

// Experiment: retain develop's vnode names and deterministic collision salting.
// The XXH3 seed and 16-byte key + LE32 namespace framing need peer vectors.
std::uint64_t VirtualPosition(NodeId node, std::size_t index, unsigned salt)
{
    auto name = "vn-" + std::to_string(index) + "#node-" + std::to_string(node);
    if (salt != 0) { name += "#" + std::to_string(salt); }
    return XXH3_64bits(name.data(), name.size());
}

std::uint64_t KeyPosition(KvnsId ns, const ResolvedKey& key)
{
    std::array<std::byte, 20> bytes;
    std::copy(key.begin(), key.end(), bytes.begin());
    for (std::size_t i = 0; i < sizeof(ns); ++i) {
        bytes[key.size() + i] = static_cast<std::byte>((ns >> (8 * i)) & 0xff);
    }
    return XXH3_64bits(bytes.data(), bytes.size());
}

}  // namespace

Router::Router() : state_(std::make_unique<State>()) {}
Router::~Router() = default;

Status Router::State::BuildRing(KvnsId ns, Range<const NodeId> nodes, std::size_t count)
{
    if (!nodes.data || !nodes.size || !count || nodes.size > Ring{}.max_size() / count) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "invalid ring size");
    }
    auto& ring = dhtViews[ns];
    ring.reserve(nodes.size * count);
    std::unordered_set<std::uint64_t> used;
    used.reserve(nodes.size * count);
    for (std::size_t i = 0; i < nodes.size; ++i) {
        for (std::size_t v = 0; v < count; ++v) {
            unsigned salt = 0;
            auto position = VirtualPosition(nodes.data[i], v, salt);
            while (!used.insert(position).second) {
                if (++salt > 4096) {
                    return Status::Error(StatusCode::INTERNAL_ERROR, "vnode collision budget");
                }
                position = VirtualPosition(nodes.data[i], v, salt);
            }
            ring.push_back({position, nodes.data[i]});
        }
    }
    std::sort(ring.begin(), ring.end(), [](const VirtualNode& a, const VirtualNode& b) {
        return a.position < b.position;
    });
    return Status::OK();
}

Status Router::Builder::Build(const GlobalView& view, std::size_t count,
                              std::shared_ptr<const Routes>& out) const
{
    if (!count) { return Status::Error(StatusCode::INVALID_ARGUMENT, "zero virtual nodes"); }
    auto candidate = std::shared_ptr<Router>(new Router());
    for (const auto& ns : view.kvnsViews) {
        auto members = ns.second;
        std::sort(members.begin(), members.end());
        members.erase(std::unique(members.begin(), members.end()), members.end());
        for (auto id : members) {
            if (!view.nodeViews.count(id)) {
                return Status::Error(StatusCode::INVALID_ARGUMENT, "unknown node in KVNS");
            }
        }
        // Publishing an empty membership removes previous routes. Lookup must fail.
        if (members.empty()) { continue; }
        auto status = candidate->state_->BuildRing(ns.first, {members.data(), members.size()}, count);
        if (!status.ok()) { return status; }
    }
    out = std::move(candidate);
    return Status::OK();
}

NodeId Router::State::Locate(const Ring& ring, std::uint64_t hash)
{
    auto it = std::lower_bound(ring.begin(), ring.end(), hash,
                               [](const VirtualNode& n, std::uint64_t p) { return n.position < p; });
    return (it == ring.end() ? ring.front() : *it).node;
}

Status Router::RouteKeys(KvnsId ns, Range<const ResolvedKey> keys, std::vector<NodeId>& out) const
{
    if (keys.size && !keys.data) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "null route input");
    }
    auto it = state_->dhtViews.find(ns);
    if (it == state_->dhtViews.end() || it->second.empty()) {
        return Status::Error(StatusCode::NOT_FOUND, "missing or empty KVNS ring");
    }
    out.resize(keys.size);
    for (std::size_t i = 0; i < keys.size; ++i) {
        out[i] = State::Locate(it->second, KeyPosition(ns, keys.data[i]));
    }
    return Status::OK();
}

}  // namespace kv::v21
