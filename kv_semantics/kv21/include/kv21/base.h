// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv_types.h"
#include <chrono>
#include <memory>

namespace kv::v21 {

using KvnsId = std::uint32_t;
using GlobalEpoch = std::uint32_t;
using WorkerId = std::size_t;
using ConnectionId = std::uint16_t;
using QpId = std::uint8_t;
using GroupId = std::uint64_t;  // Logical SGE group and ring index, not a wire field.
using WRGroupId = std::uint32_t;
using SlotId = std::uint16_t;
using TimePoint = std::chrono::steady_clock::time_point;
static_assert(kCacheKeySizeBytes == 16 && sizeof(BinaryKey) == 16,
              "KVClient 2.2 requires its isolated 16-byte SDK");
using ResolvedKey = BinaryKey;  // Same 16 bytes from CacheKey through routing and encoding.

enum class Command { Exist, Load, Store, Delete, GetCustomInfo, KeepAlive };
enum class Target { M800, M900 };
enum class Backend { CpuRoce, NpuRoce };
enum class SourceRole { Primary, Standby };

struct SourceEndpoint {
    NodeEndpoint endpoint;
    SourceRole role;
    std::uint32_t gidIndex;
};

// Parsed instance inputs, not new KvClientConfig defaults. All counts are per instance.
struct IoLimits {
    std::size_t sendCores;
    std::size_t workersPerCore;
    std::size_t batchIo;
    std::size_t maxInflightWqe;
    Backend backend;
    std::int32_t numaNode;
    std::chrono::milliseconds ioSendTimeout{1000};  // ErrorTask age only.
    std::int32_t maxInflightNode{32};  // -1 disables the node limit.
    std::chrono::seconds busyDuration;
};

struct ConnectionOptions {
    std::vector<SourceEndpoint> sources;
    std::size_t dataQps;
    std::size_t maxInflightIo;
    std::uint32_t priority;
    std::uint32_t tos;
    std::chrono::milliseconds keepAliveTimeout;
    std::chrono::milliseconds keepAliveInterval;
    std::vector<std::chrono::seconds> reconnectDelays;
    std::size_t snapshotCapacity;
    bool adminQp{true};  // M900 only. Preserve the existing laboratory fixture default.
};

// A view is borrowed only until the synchronous call returns.
template <class T> struct Range {
    T* data;
    std::size_t size;
};

}  // namespace kv::v21
