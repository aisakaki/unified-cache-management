// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/dispatch.h"
#include <algorithm>
#include <cstring>

// Host simulator only. DW0..DW15 and entries follow develop's KV batch SQE;
// response MR key and the host response protocol below are NOT a disk ABI.
namespace kv::v21::codec {
inline constexpr std::size_t kHeader = 64;
inline constexpr std::size_t kResponseHeader = 16;
inline constexpr std::size_t kMaxItems = sizeof(WriteRsp::payload) - kResponseHeader;

template<class UInt>
inline void Put(std::byte* p, UInt value) noexcept
{
    for (std::size_t i = 0; i != sizeof(UInt); ++i) {
        p[i] = std::byte((value >> (8 * i)) & 255);
    }
}
template<class UInt>
inline UInt Get(const std::byte* p) noexcept
{
    UInt value{};
    for (std::size_t i = 0; i != sizeof(UInt); ++i) {
        value |= UInt(std::to_integer<unsigned char>(p[i])) << (8 * i);
    }
    return value;
}

inline bool IsData(Command op) noexcept { return op == Command::Load || op == Command::Store; }
inline std::size_t Stride(Command op) noexcept { return IsData(op) ? 36 : 16; }
inline std::uint8_t Opcode(Command command) noexcept
{
    switch (command) {
        case Command::Exist: return 0x0c;
        case Command::Store: return 0x45;
        case Command::Load: return 0x46;
        case Command::Delete: return 0x08;
        case Command::KeepAlive: return 0xf4;
        default: return 0;
    }
}

struct Request {
    Command command{};
    KvnsId kvns{};
    PathId path{};
    bool signaled{};
    std::size_t ioNum{};
    std::uint64_t responseAddress{};
    std::vector<ResolvedIo> io;
    std::vector<std::uint32_t> mrKeys;
};

inline Status DecodeRequest(const SGEBuffer& slot, Request& req)
{
    const auto* p = slot.payload;
    const auto op = Get<std::uint8_t>(p);
    switch (op) {
        case 0x0c: req.command = Command::Exist; break;
        case 0x45: req.command = Command::Store; break;
        case 0x46: req.command = Command::Load; break;
        case 0x08: req.command = Command::Delete; break;
        case 0xf4: req.command = Command::KeepAlive; break;
        default: return Status::Error(StatusCode::UNSUPPORTED, "unknown lab SQE opcode");
    }
    req.path = {Get<ConnectionId>(slot.meta + 3), Get<QpId>(slot.meta + 5)};
    req.signaled = (Get<std::uint8_t>(slot.meta + 2) & 1) != 0;
    req.ioNum = Get<std::uint8_t>(slot.meta + 6);
    req.kvns = Get<KvnsId>(p + 4);
    req.responseAddress = Get<std::uint64_t>(p + 12);
    const bool probe = req.command == Command::KeepAlive;
    const auto n = Get<std::uint16_t>(p + 40);
    if (!req.responseAddress || !req.ioNum || req.ioNum > kMaxItems ||
        (probe ? (n != 0 || req.ioNum != 1) : n != req.ioNum) ||
        Get<std::uint32_t>(p + 32) != n * Stride(req.command) ||
        Get<SlotId>(p + 2) != Get<SlotId>(slot.meta)) {
        return Status::Error(StatusCode::INVALID_ARGUMENT, "malformed lab SQE");
    }
    req.io.assign(n, ResolvedIo{});
    req.mrKeys.resize(IsData(req.command) ? n : 0);
    for (std::size_t i = 0; i < n; ++i) {
        const auto* e = p + kHeader + i * Stride(req.command);
        auto& io = req.io[i];
        io.kvns = req.kvns;
        if (IsData(req.command)) {
            io.offset = Get<std::uint32_t>(e);
            io.buffer.region.addr = Get<std::uint64_t>(e + 20);
            io.buffer.region.size = Get<std::uint32_t>(e + 28) & 0x00ffffffU;
            req.mrKeys[i] = Get<std::uint32_t>(e + 31);
            if (!io.buffer.region.addr || !io.buffer.region.size || e[35] != std::byte{0x40}) {
                return Status::Error(StatusCode::INVALID_ARGUMENT, "invalid data descriptor");
            }
            e += 4;
        }
        std::memcpy(io.key.data(), e, io.key.size());
    }
    return Status::OK();
}

// Atomic CPU accesses to existing wire storage (C++17, Clang/GCC). No device fence implied.
inline GroupId LoadPosition(const RingPosition& p) noexcept
{
    return __atomic_load_n(&p.groupId, __ATOMIC_ACQUIRE);
}
inline void StorePosition(RingPosition& p, GroupId id) noexcept
{
    __atomic_store_n(&p.groupId, id, __ATOMIC_RELEASE);
}

inline WRGroup& Group(const BufferLayout& layout, WRGroupId id) noexcept
{
    auto* p = static_cast<std::byte*>(layout.shareAddr.hostAddr) + layout.responseOffset;
    return *reinterpret_cast<WRGroup*>(p + id * sizeof(WRGroup));
}
inline WriteRsp& Response(const BufferLayout& layout, SlotKey key) noexcept
{
    return Group(layout, key.wrGroupId).slots[key.slotId];
}

inline constexpr StatusCode kCodes[] = {
    StatusCode::OK, StatusCode::INVALID_ARGUMENT, StatusCode::NOT_INITIALIZED, StatusCode::TIMEOUT,
    StatusCode::NOT_FOUND, StatusCode::PARTIAL_FAILED, StatusCode::CONNECTION_ERROR,
    StatusCode::IO_ERROR, StatusCode::BUFFER_NOT_REGISTERED, StatusCode::BUFFER_NOT_SUPPORTED,
    StatusCode::TASK_NOT_FOUND, StatusCode::RESOURCE_BUSY, StatusCode::UNSUPPORTED,
    StatusCode::INTERNAL_ERROR, StatusCode::CANCELED, StatusCode::ENTRY_RETRY_ADVISED,
    StatusCode::ENTRY_NO_RETRY_ADVISED, StatusCode::ENTRY_KEY_NOT_FOUND,
    StatusCode::ENTRY_DATA_NOT_EXIST, StatusCode::ENTRY_DELETE_FAILED,
    StatusCode::ENTRY_KEY_NOT_EXIST, StatusCode::ENTRY_KEY_EXIST,
    StatusCode::CQE_INVALID_COMMAND_OPCODE, StatusCode::CQE_INVALID_FIELD_IN_COMMAND,
    StatusCode::CQE_INTERNAL_ERROR, StatusCode::CQE_WRITE_FAULT, StatusCode::CQE_UNRECOVERED_READ_ERROR,
    StatusCode::CQE_KEY_NOT_EXIST, StatusCode::CQE_IO_TIMEOUT, StatusCode::CQE_KEY_ALREADY_EXISTED,
    StatusCode::CQE_OUT_OF_CREATE_SIZE, StatusCode::CQE_RESOURCE_BUSY, StatusCode::CQE_CHECK_RESULT_BUFFER
};
inline constexpr std::size_t kCodeCount = sizeof(kCodes) / sizeof(kCodes[0]);
static_assert(kCodeCount <= 64);
inline std::uint8_t CodeIndex(StatusCode code) noexcept
{
    const auto* it = std::find(kCodes, kCodes + kCodeCount, code);
    return static_cast<std::uint8_t>(it - kCodes);
}

// Experimental host-only latch for duplicate Fake writes: 0 empty, 1 owned, 2 visible.
// It cannot arbitrate a real RDMA writer or identify stale writes to a recycled slot.
inline bool Ready(const WriteRsp& rsp) noexcept
{
    return __atomic_load_n(reinterpret_cast<const unsigned char*>(rsp.payload),
                           __ATOMIC_ACQUIRE) == 2;
}
inline bool Publish(WriteRsp& rsp, StatusCode status, Range<const IoResult> results = {}) noexcept
{
    if (results.size > kMaxItems || (results.size && !results.data) ||
        CodeIndex(status) >= kCodeCount) {
        return false;
    }
    for (std::size_t i = 0; i < results.size; ++i) {
        if (CodeIndex(results.data[i].code) >= kCodeCount) { return false; }
    }
    auto* flag = reinterpret_cast<unsigned char*>(rsp.payload);
    unsigned char expected = 0;
    if (!__atomic_compare_exchange_n(flag, &expected, 1, false, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE)) {
        return false;
    }
    rsp.payload[1] = std::byte(CodeIndex(status));
    rsp.payload[2] = std::byte(results.size);
    for (std::size_t i = 0; i < results.size; ++i) {
        const auto& result = results.data[i];
        auto bits = CodeIndex(result.code);
        if (result.exists.has_value()) { bits |= result.exists.value() ? 0xc0 : 0x80; }
        rsp.payload[kResponseHeader + i] = std::byte(bits);
    }
    __atomic_store_n(flag, 2, __ATOMIC_RELEASE);
    return true;
}
}  // namespace kv::v21::codec
