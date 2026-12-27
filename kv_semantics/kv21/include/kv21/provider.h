// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/path.h"
#include "kv21/wire.h"

namespace kv::v21 {

enum class MemType { Mirror, Share };
struct MemAddr {
    void* hostAddr;
    void* deviceAddr;
};
struct RingBuffer {
    WorkerId worker;
    GroupId firstSGEGroupId;
    GroupId lastSGEGroupId;
    std::size_t stride;
    RingProgress* host;
    RingProgress* device;  // NPU: separate HBM ring. Host never dereferences this address.
};
struct BufferLayout {
    MemAddr mirrorAddr;
    MemAddr shareAddr;
    std::size_t groupCount;  // ceil(maxInflightWqe / 1024) + workerCount.
    std::size_t wrGroupCount;  // 4 * groupCount.
    std::size_t responseOffset;  // Both backends reserve 4 KiB for Host rings.
    std::vector<RingBuffer> rings;
};
struct RegistrationOutcome {
    std::size_t regionIndex;
    std::uint64_t nic;
    std::uint64_t protectionDomain;
    Status status;
    std::optional<RegisteredMemory> mapping;
    std::optional<Status> rollback;
};
struct MrUse {
    Buffer range;
    std::uint32_t mrKey;
};
struct SealedGroup {
    WorkerId worker;
    GroupId id;
    WRGroupId wrGroupId;
    std::size_t slotCount;
    const SGEGroup* image;  // Host view; fixed allocation, immutable to the consumer.
};
struct QpEvent {
    PathId path;
    std::uint32_t deviceEvent;
};
class Provider {
public:
    virtual ~Provider() = default;
    virtual Status Init(const IoLimits&, const ConnectionOptions&) = 0;
    virtual Status Start(const BufferLayout&) = 0;
    // Stop new sends, retain memory and response writers until the device is quiescent.
    virtual Status Quiesce() = 0;
    virtual Status Shutdown() = 0;
    virtual Status CreateConnection(const ConnectionSpec&, NegotiatedPath&) = 0;
    // Asynchronous request, coalesced per QP. Acceptance never retires a command.
    virtual Status RequestQPError(PathId) = 0;
    virtual Status DeleteConnection(ConnectionId) = 0;
    // No event: IN_PROGRESS, no output. The watcher must be stoppable.
    virtual Status PollQPEvent(QpEvent&) = 0;
    // Required evidence, not a timer. If proof is unavailable do not reuse the group.
    virtual Status CheckWritersStopped(WRGroupId wrGroupId) const = 0;
    virtual Status Malloc(std::size_t bytes, MemType, MemAddr&) = 0;
    virtual Status Free(MemType, MemAddr&) = 0;
    virtual Status RegisterRegions(Range<const MemoryRegion>, std::vector<RegisteredMemory>&,
                                   std::vector<RegistrationOutcome>&) = 0;
    virtual Status UnregisterRegions(Range<const RegisteredMemory>,
                                     std::vector<RegistrationOutcome>&) = 0;
    // Registration and backing memory must remain valid from enqueue to last device access.
    // Resolve by selected NIC + protection domain, never by the first token.
    virtual Status ResolveMemory(const SelectedPath&, Range<const Buffer>, Range<MrUse>) const = 0;
    // Transfer at CALL, including a synchronous failure. Never retry or roll back in caller.
    // Pin all needed identities before reuse. No retained references to stack arguments.
    virtual Status AsyncSend(const SealedGroup&, const MemAddr& mirrorAddr,
                             const MemAddr& shareAddr) noexcept = 0;
};

}  // namespace kv::v21
