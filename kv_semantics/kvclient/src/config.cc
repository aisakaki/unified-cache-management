// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include "config.h"
#include <algorithm>
#include <charconv>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <string_view>
#include "kv_client_instance.h"
#include "key_resolver.h"
#include "kvclient/wire.h"

#define XXH_INLINE_ALL
#include "xxhash.h"

namespace kvclient {
namespace {

using Attrs = std::unordered_map<std::string, std::string>;

std::string Trim(std::string_view value)
{
    const auto first = value.find_first_not_of(" \r\n\t");
    if (first == std::string_view::npos) { return {}; }
    const auto last = value.find_last_not_of(" \r\n\t");
    return std::string(value.substr(first, last - first + 1));
}

std::vector<std::string> Split(std::string_view text, char separator = ',')
{
    std::vector<std::string> values;
    while (!text.empty()) {
        const auto end = text.find(separator);
        values.push_back(Trim(text.substr(0, end)));
        if (values.back().empty()) { throw std::invalid_argument("empty list element"); }
        if (end == std::string_view::npos) { break; }
        text.remove_prefix(end + 1);
        if (text.empty()) { throw std::invalid_argument("trailing list separator"); }
    }
    return values;
}

std::string Get(const Attrs& attrs, const std::string& key, std::string fallback = {})
{
    auto it = attrs.find(key);
    return it == attrs.end() ? std::move(fallback) : it->second;
}

template <typename T>
T ParseNumber(std::string_view value, const std::string& key, T low, T high)
{
    T parsed{};
    auto r = std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (r.ec != std::errc{} || r.ptr != value.data() + value.size() || parsed < low ||
        parsed > high) {
        throw std::invalid_argument("invalid " + key);
    }
    return parsed;
}

template <typename T>
T Number(const Attrs& attrs, const std::string& key, T fallback, T min = 1,
         T max = std::numeric_limits<T>::max())
{
    auto it = attrs.find(key);
    return it == attrs.end() ? fallback : ParseNumber(it->second, key, min, max);
}

NodeEndpoint Endpoint(const std::string& ip, const std::string& port)
{
    if (ip.empty()) { throw std::invalid_argument("empty endpoint"); }
    NodeEndpoint ep;
    ep.ip = ip;
    ep.port = ParseNumber<std::uint16_t>(port, "port", 0, 65535);
    return ep;
}

void ReadSources(const Attrs& attrs, ConnectionOptions& options)
{
    for (const auto& value : Split(Get(attrs, "srcIpConfig"), ';')) {
        auto parts = Split(value);
        if (parts.size() != 5 || (parts[2] != "master" && parts[2] != "slaver")) {
            throw std::invalid_argument(
                "expected srcIpConfig = ip,port,master|slaver,gidIndex,rocePort");
        }
        auto ep = Endpoint(parts[0], parts[1]);
        auto gid = ParseNumber<std::uint32_t>(parts[3], "gidIndex", 0, UINT32_MAX);
        ep.hcaPort = ParseNumber<unsigned>(parts[4], "rocePort", 1, 255);
        options.sources.push_back(
            {std::move(ep), parts[2] == "master" ? SourceRole::Primary : SourceRole::Standby, gid});
    }
    if (!options.sources.empty() &&
        std::none_of(options.sources.begin(), options.sources.end(),
                     [](auto& s) { return s.role == SourceRole::Primary; })) {
        throw std::invalid_argument("at least one primary source required");
    }
}

void ReadConnections(const Attrs& a, ConnectionOptions& c)
{
    c.adminQp = Number<int>(a, "admin.qp", 0, 0, 1) != 0;
    c.dataQps = Number<std::size_t>(a, "qp.num", 8, 1, c.adminQp ? 255 : 256);
    c.maxInflightIo =
        Number<std::size_t>(a, "qp.max.inflight.io", 256, 1, SIZE_MAX / (c.dataQps + c.adminQp));
    c.priority = Number<unsigned>(a, "priority", 3, 0, 7);
    c.tos = Number<unsigned>(a, "tos", 104, 0, 255);
    c.rdmaTimeout = std::chrono::milliseconds(Number<unsigned>(a, "rdma.timeout.ms", 1000));
    c.rdmaRetryTime = Number<unsigned>(a, "rdma.retry.time", 7, 0);
    c.keepAliveTimeout = std::chrono::seconds(Number<unsigned>(a, "keepalive.timeout.s", 5, 0));
    c.keepAliveInterval =
        std::chrono::milliseconds(Number<unsigned>(a, "keepalive.interval.ms", 100));
    c.snapshotCapacity = Number<std::size_t>(a, "snapshot.capacity", 4);
    if (a.count("reconnection.interval.s")) {
        c.reconnectDelays.clear();
        for (const auto& seconds : Split(a.at("reconnection.interval.s"))) {
            c.reconnectDelays.emplace_back(
                ParseNumber<unsigned>(seconds, "reconnection.interval.s", 1, UINT32_MAX));
        }
        if (c.reconnectDelays.empty()) { throw std::invalid_argument("empty reconnect schedule"); }
    }
    ReadSources(a, c);
}

void ReadIo(const Attrs& a, IoLimits& io)
{
    io.sendCores = Number<std::size_t>(a, "io.send.core.num", 1);
    io.workersPerCore = Number<std::size_t>(a, "io.prepare.cores.per.send.core", 2);
    io.responseCores = Number<std::size_t>(a, "io.response.core.num", 1);
    io.batchIo = Number<std::size_t>(a, "batch.io.num", 16);
    io.maxInflightWqe = Number<std::size_t>(a, "max.inflight.wqe", 8192);
    io.maxInflightNode = Number<int>(a, "max.inflight.node", 32, -1);
    if (!io.maxInflightNode) { throw std::invalid_argument("invalid max.inflight.node"); }
    io.numaNode = Number<int>(a, "send.core.numa.node", -1, -1);
    io.ioSendTimeout = std::chrono::milliseconds(Number<unsigned>(a, "io.send.timeout.ms", 1000));
    io.busyDuration = std::chrono::seconds(Number<unsigned>(a, "busy.duration.s", 1, 0));
}

void AddDestination(const kv::TransportConfig& dst, const Attrs& attrs, GlobalView& view)
{
    auto type = Get(dst.attrs, "node.type", Get(attrs, "node.type", "M800"));
    if (type != "M800" && type != "M900") { throw std::invalid_argument("unknown node.type"); }
    const auto backend = type == "M900" ? Target::M900 : Target::M800;
    auto [it, inserted] = view.nodeViews.try_emplace(dst.nodeId);
    auto& node = it->second;
    if (inserted) {
        node.nodeId = dst.nodeId;
        node.nodeType = backend;
        node.state = NodeState::Up;
    } else if (node.nodeType != backend) {
        throw std::invalid_argument("conflicting node types");
    }
    if (dst.endpoints.empty()) {
        node.endpoints.push_back(Endpoint("127.0.0.1", "0"));
    } else {
        node.endpoints.insert(node.endpoints.end(), dst.endpoints.begin(), dst.endpoints.end());
    }
    for (const auto& name : Split(Get(dst.attrs, "kvns", Get(attrs, "kvns")))) {
        auto& ids = view.kvnsViews[kv::HashNamespace(name)];
        if (std::find(ids.begin(), ids.end(), dst.nodeId) == ids.end()) {
            ids.push_back(dst.nodeId);
        }
    }
}

void ReadView(const kv::KvClientConfig& input, RuntimeConfig& config)
{
    const auto& a = input.attrs;
    auto& view = config.view;
    const auto role = Get(a, "role", "Master");
    if (role == "Master") {
        view.role = ViewRole::Master;
    } else if (role == "Local-Slaver") {
        view.role = ViewRole::LocalSlaver;
    } else if (role == "Remote-Slaver") {
        view.role = ViewRole::RemoteSlaver;
    } else {
        throw std::invalid_argument("unknown role");
    }
    const bool dynamic = a.count("view.file") || a.count("view.server.count") ||
                         a.count("view.server.ips") || a.count("view.server.name") ||
                         a.count("view.server.type") || !input.viewServiceAddrs.empty() ||
                         view.role != ViewRole::Master;
    view.mode = Number<int>(a, "view.mode", dynamic, 0, 1) ? ViewMode::Dynamic : ViewMode::Static;
    view.virtualNodes = Number<std::size_t>(a, "dht.virtual.node.num", 20);
    // Both durations are converted to steady_clock ticks and added to now.
    const auto maxMinutes = std::chrono::duration_cast<std::chrono::minutes>(
                                (TimePoint::max() - std::chrono::steady_clock::now()) / 2)
                                .count();
    view.refreshInterval =
        std::chrono::minutes(Number<std::int64_t>(a, "refresh.interval.minute", 5, 1, maxMinutes));
    view.refreshTimeout =
        std::chrono::minutes(Number<std::int64_t>(a, "refresh.timeout.minute", 5, 1, maxMinutes));
    view.exchangeName = Get(a, "view.exchange.name");
    view.masterFile = Get(a, "view.master.file");
    if (view.mode == ViewMode::Static) {
        if (input.transportConfigs.empty()) {
            kv::TransportConfig single;
            single.nodeId = 1;
            AddDestination(single, a, view.staticView);
        }
        for (const auto& dst : input.transportConfigs) { AddDestination(dst, a, view.staticView); }
        if (view.staticView.kvnsViews.empty()) {
            throw std::invalid_argument("static view requires kvns");
        }
        return;
    }
    if (view.role != ViewRole::Master) { return; }
    const auto count = Number<std::size_t>(a, "view.server.count", 1);
    for (std::size_t i = 0; i < count; ++i) {
        auto prefix = a.count("view.server.count") ? "source." + std::to_string(i) + "." : "";
        SourceConfig src{};
        src.name = Get(a, prefix + "view.server.name", "default");
        src.id = XXH32(src.name.data(), src.name.size(), 0);
        const auto type = Get(a, prefix + "view.server.type", "CephMonitor");
        if (type != "Native" && type != "CephMonitor") {
            throw std::invalid_argument("unknown view.server.type");
        }
        src.target = type == "Native" ? Target::M900 : Target::M800;
        const auto file = Get(a, prefix + "view.file");
        auto ips = Split(Get(a, prefix + "view.server.ips"));
        if (ips.empty()) { ips = input.viewServiceAddrs; }
        if (ips.empty() && !file.empty()) { ips.push_back("127.0.0.1"); }
        for (const auto& address : ips) {
            auto ep = Endpoint(address, "0");
            if (!file.empty()) { ep.attrs.emplace("view.file", file); }
            src.seeds.push_back(std::move(ep));
        }
        view.sources.push_back(std::move(src));
    }
}

void ReadFile(const std::filesystem::path& path, kv::KvClientConfig& config, bool ipOnly)
{
    std::ifstream in(path);
    if (!in) { throw std::ios_base::failure("cannot open " + path.string()); }
    auto& a = config.attrs;
    std::string line, source, section;
    std::size_t destination = config.transportConfigs.size();
    while (std::getline(in, line)) {
        const auto text = Trim(std::string_view(line).substr(0, line.find('#')));
        if (text.empty()) { continue; }
        if (text.front() == '[' && text.back() == ']') {
            section = text.substr(1, text.size() - 2);
            source.clear();
            if (section == "Native" || section == "CephMonitor") {
                auto n = Number<std::size_t>(a, "view.server.count", 0, 0);
                source = "source." + std::to_string(n) + ".";
                a["view.server.count"] = std::to_string(n + 1);
                a[source + "view.server.type"] = section;
            }
            if (section == "DstConfig") { destination = config.transportConfigs.size(); }
            continue;
        }
        auto pos = text.find('=');
        if (pos == std::string::npos) { throw std::invalid_argument("expected key=value"); }
        const auto key = Trim(text.substr(0, pos));
        auto value = Trim(text.substr(pos + 1));
        if (key.empty() || value.empty()) {
            throw std::invalid_argument("missing config key or value");
        }
        if (key == "ip.config.path") {
            if (ipOnly) { throw std::invalid_argument("recursive ip.config.path"); }
            ReadFile(path.parent_path() / value, config, true);
        } else if (key == "srcIpConfig") {
            auto& current = a[key];
            if (!current.empty()) { current += ';'; }
            current += value;
        } else if (key == "dstIpConfig") {
            const auto fields = Split(value);
            if (fields.size() != 3) {
                throw std::invalid_argument("expected dstIpConfig = ip,port,nodeId");
            }
            kv::TransportConfig dst;
            dst.providerType = kv::TransProviderType::FAKE;
            dst.nodeId = ParseNumber<NodeId>(fields[2], "nodeId", 0, UINT64_MAX);
            dst.endpoints.push_back(Endpoint(fields[0], fields[1]));
            config.transportConfigs.push_back(std::move(dst));
        } else if ((key == "kvns" || key == "node.type") && section == "DstConfig") {
            if (destination == config.transportConfigs.size()) {
                throw std::invalid_argument("expected dstIpConfig before " + key);
            }
            for (auto i = destination; i < config.transportConfigs.size(); ++i) {
                config.transportConfigs[i].attrs[key] = value;
            }
        } else if (key == "client.max_inflight_tasks" || key == "client.maxInflightTasks") {
            // Preserve the SDK field for callers that read back the configuration.
            config.maxInflightTasks = ParseNumber<unsigned>(value, key, 0, UINT32_MAX);
        } else if (key == "wait_timeout_ms" || key == "waitTimeoutMs") {
            config.defaultWaitTimeoutMs = ParseNumber<std::uint64_t>(value, key, 1, UINT64_MAX);
        } else if (key == "client.client_id" || key == "client.clientId") {
            config.clientId = value;
        } else if (key == "client.namespace_value_sizes") {
            for (const auto& item : Split(value)) {
                auto sep = item.rfind(':');
                if (sep == 0 || sep == std::string::npos ||
                    !config.namespaceValueSizes
                         .emplace(
                             Trim(item.substr(0, sep)),
                             ParseNumber<std::size_t>(Trim(item.substr(sep + 1)), key, 1, SIZE_MAX))
                         .second) {
                    throw std::invalid_argument("invalid namespace value size");
                }
            }
        } else if (key == "inference.engine") {
            if (value == "generic") {
                config.keyResolution.engine = kv::InferenceEngine::GENERIC;
            } else if (value == "vllm_ascend") {
                config.keyResolution.engine = kv::InferenceEngine::VLLM_ASCEND;
            } else if (value == "sglang") {
                config.keyResolution.engine = kv::InferenceEngine::SGLANG;
            } else {
                throw std::invalid_argument("unknown inference.engine");
            }
        } else {
            if (key == "view.file" || key == "view.master.file") {
                value = (path.parent_path() / value).string();
            }
            a[source + key] = std::move(value);
        }
    }
    if (in.bad()) { throw std::ios_base::failure("failed reading " + path.string()); }
}

}  // namespace

Status ReadSgeGroupCapacity(const kv::KvClientConfig& config, IoLimits& limits)
{
    try {
        limits.sgesPerGroup =
            Number<std::size_t>(config.attrs, "sge.group.capacity", IoLimits{}.sgesPerGroup,
                                kMinSlotsPerGroup, kSlotsPerGroup);
        return Status::OK();
    } catch (const std::invalid_argument& error) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, error.what());
    }
}

Status ParseConfig(const kv::KvClientConfig& input, RuntimeConfig& out)
{
    try {
        RuntimeConfig parsed;
        auto status = ReadSgeGroupCapacity(input, parsed.io);
        if (!status.ok()) { return status; }
        if (input.sharedProviderMode != kv::SharedProviderMode::INDEPENDENT) {
            return Status::Error(StatusCode::UNSUPPORTED, "each instance owns its provider");
        }
        if (input.enableOffsetMapping) {
            return Status::Error(StatusCode::UNSUPPORTED,
                                 "offset mapping needs an external layout");
        }
        parsed.providerType = Get(input.attrs, "provider.type", parsed.providerType);
        if (parsed.providerType != "FAKE" && parsed.providerType != "CPU-RoCE" &&
            parsed.providerType != "NPU-RoCE") {
            throw std::invalid_argument("unknown provider.type");
        }
        ReadIo(input.attrs, parsed.io);
        ReadConnections(input.attrs, parsed.connection);
        ReadView(input, parsed);
        out = std::move(parsed);
        return Status::OK();
    } catch (const std::invalid_argument& error) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, error.what());
    } catch (const std::bad_alloc&) {
        return {StatusCode::RESOURCE_BUSY, {}};
    }
}

}  // namespace kvclient

namespace kv {

Status KvClientConfig::LoadFromFile(const std::string& file, KvClientConfig& config)
{
    try {
        KvClientConfig loaded;
        kvclient::ReadFile(file, loaded, false);
        kvclient::RuntimeConfig parsed;
        auto status = kvclient::ParseConfig(loaded, parsed);
        if (status.ok()) { config = std::move(loaded); }
        return status;
    } catch (const std::invalid_argument& error) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, error.what());
    } catch (const std::ios_base::failure& error) {
        return Status::Error(StatusCode::NOT_FOUND, error.what());
    } catch (const std::exception& error) {
        return Status::Error(StatusCode::INTERNAL_ERROR, error.what());
    }
}

Status Init(const std::string&, const std::string&) { return {StatusCode::UNSUPPORTED, {}}; }

}  // namespace kv
