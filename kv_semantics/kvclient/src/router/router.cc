// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <string_view>
#include <unordered_set>
#include "kvclient/view.h"
#include "router_impl.h"

namespace kvclient {
namespace {

// Match the CRC32-IEEE position and virtual node labels of client/router/router.cc.
std::uint32_t Hash(std::string_view bytes)
{
    static constexpr auto table = [] {
        std::array<std::uint32_t, 256> values{};
        for (std::uint32_t i = 0; i < values.size(); ++i) {
            auto crc = i;
            for (int bit = 0; bit < 8; ++bit) { crc = (crc >> 1) ^ ((crc & 1) ? 0xedb88320U : 0U); }
            values[i] = crc;
        }
        return values;
    }();
    auto crc = 0xffffffffU;
    for (unsigned char byte : bytes) { crc = table[(crc ^ byte) & 255U] ^ (crc >> 8); }
    return crc ^ 0xffffffffU;
}

// Explicit byte order makes the ring independent of host integer representation.
template <typename T>
void WriteLittleEndian(std::byte* dest, T value)
{
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        dest[i] = static_cast<std::byte>(value & 0xff);
        value >>= 8;
    }
}

}  // namespace

Router::Router() noexcept = default;
Router::~Router() = default;

Status RouterImpl::BuildRing(KvnsId id, Range<const NodeId> nodes, std::size_t virtualNodes)
{
    Ring ring;
    if (!nodes.size || !nodes.data || !virtualNodes ||
        virtualNodes > ring.max_size() / nodes.size) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "invalid DHT dimensions");
    }
    std::vector<NodeId> members(nodes.data, nodes.data + nodes.size);
    std::sort(members.begin(), members.end());
    members.erase(std::unique(members.begin(), members.end()), members.end());
    const auto points = members.size() * virtualNodes;
    if (points > std::numeric_limits<std::uint32_t>::max()) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "too many points for CRC32");
    }
    ring.reserve(points);
    std::unordered_set<std::uint32_t> positions;
    positions.reserve(points);
    for (auto node : members) {
        const auto suffix = "#node-" + std::to_string(node);
        for (std::size_t index = 0; index < virtualNodes; ++index) {
            const auto key = "vn-" + std::to_string(index) + suffix;
            auto position = Hash(key);
            for (std::size_t salt = 1; !positions.insert(position).second; ++salt) {
                if (salt > 4096) {
                    return Status::Error(StatusCode::INTERNAL_ERROR, "DHT ring collision");
                }
                position = Hash(key + "#" + std::to_string(salt));
            }
            ring.push_back({position, node});
        }
    }
    // Membership order must not affect ties, even across independently built snapshots.
    std::sort(ring.begin(), ring.end(), [](const VirtualNode& a, const VirtualNode& b) {
        return a.position < b.position || (a.position == b.position && a.node < b.node);
    });
    dhtViews.emplace(id, std::move(ring));
    return Status::OK();
}

NodeId RouterImpl::Locate(const Ring& ring, std::uint64_t point)
{
    auto found =
        std::lower_bound(ring.begin(), ring.end(), point,
                         [](const VirtualNode& v, std::uint64_t p) { return v.position < p; });
    return (found == ring.end() ? ring.front() : *found).node;
}

Status Router::Build(const GlobalView& view, std::size_t virtualNodes, Router& out)
{
    if (!virtualNodes) { return Status::Error(StatusCode::INVALID_ARGUMENT, "zero virtual nodes"); }
    if (view.kvnsViews.empty()) {
        if (view.nodeViews.empty()) { return Status::Error(StatusCode::NOT_FOUND, "empty view"); }
        return Status::Error(StatusCode::INVALID_ARGUMENT, "missing KVNS membership");
    }
    auto state = std::make_unique<RouterImpl>();
    for (const auto& [id, members] : view.kvnsViews) {
        for (auto node : members) {
            if (!view.nodeViews.count(node)) {
                return Status::Error(StatusCode::INVALID_ARGUMENT,
                                     "KVNS references an unknown node");
            }
        }
        auto status = state->BuildRing(id, {members.data(), members.size()}, virtualNodes);
        if (!status.ok()) { return status; }
    }
    out.impl_ = std::move(state);
    return Status::OK();
}

Status Router::RouteKeys(KvnsId id, Range<const ResolvedKey> keys, std::vector<NodeId>& out) const
{
    if (!impl_) { return Status::Error(StatusCode::NOT_INITIALIZED, "no snapshot router"); }
    if (keys.size && !keys.data) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "missing route keys");
    }
    const auto found = impl_->dhtViews.find(id);
    if (found == impl_->dhtViews.end()) {
        return Status::Error(StatusCode::NOT_FOUND, "unknown KVNS");
    }
    const auto& ring = found->second;
    out.resize(keys.size);
    std::array<std::byte, sizeof(ResolvedKey) + sizeof(KvnsId)> input{};
    WriteLittleEndian(input.data() + sizeof(ResolvedKey), id);
    for (std::size_t i = 0; i < keys.size; ++i) {
        std::memcpy(input.data(), keys.data[i].data(), sizeof(ResolvedKey));
        out[i] = RouterImpl::Locate(
            ring, Hash({reinterpret_cast<const char*>(input.data()), input.size()}));
    }
    return Status::OK();
}

}  // namespace kvclient
