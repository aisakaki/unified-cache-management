// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#pragma once

#include <endian.h>
#include <iterator>
#include "buffer/host_wire.h"
#include "proto/kv_protocol.h"

namespace kvclient::hostwire {

inline constexpr std::size_t kSqeHeader = kv::kSqeDwordCount * sizeof(std::uint32_t);
inline constexpr std::size_t kCqeHeader = kv::kCqeDwordCount * sizeof(std::uint32_t);

// RDMA starts at the final spare meta byte. Host status and retry budget stay outside DMA.
inline constexpr std::size_t kWriteOffset = 8;
static_assert(kRetriesLeft < kWriteOffset &&
              kWriteOffset + sizeof(WriteRsp::payload) <= sizeof(WriteRsp));
static_assert(sizeof(WriteRsp) % 4 == 0 && sizeof(WRGroup) % 4 == 0);
inline std::byte* Reply(WriteRsp& slot) noexcept
{ return reinterpret_cast<std::byte*>(&slot) + kWriteOffset; }
inline const std::byte* Reply(const WriteRsp& slot) noexcept
{ return reinterpret_cast<const std::byte*>(&slot) + kWriteOffset; }
inline bool Received(const WriteRsp& slot, std::uint16_t cid) noexcept
{
    // The peer publishes DWORD 3 (status + CID) last. A submitted CID is never zero.
    auto* marker = reinterpret_cast<const std::uint32_t*>(Reply(slot) + 12);
    return (le32toh(__atomic_load_n(marker, __ATOMIC_ACQUIRE)) & 0xffffU) == cid;
}

inline std::uint16_t Cid(const SGEBuffer& slot) noexcept
{ return Read<std::uint32_t>(slot.payload, 0) >> 16; }
inline std::size_t SqeSize(const SGEBuffer& slot) noexcept
{ return kSqeHeader + Read<std::uint32_t>(slot.payload, 32); }

inline Command Op(const std::byte* header) noexcept
{ return static_cast<Command>(Read<std::uint8_t>(header, kCommand)); }
inline bool Data(Command command) noexcept
{ return command == Command::Load || command == Command::Store; }
inline std::size_t Limit(Command command, std::size_t mtu) noexcept
{
    const auto capacity = std::min(mtu, sizeof(SGEBuffer::payload));
    if (capacity < kSqeHeader) { return 0; }
    if (command == Command::KeepAlive || command == Command::GetCustomInfo) { return 1; }
    const auto bytes = capacity - kSqeHeader;
    if (Data(command)) { return std::min(kv::kMaxBatchNumber, bytes / kv::kBatchEntrySizeBytes); }
    const auto limit =
        command == Command::Exist ? kv::kMaxExistBatchNumber : kv::kMaxDeleteBatchNumber;
    return std::min(limit, bytes / kv::kKeyEntrySizeBytes);
}

// Local per-entry errors in FakeProvider can include SDK codes with no disk equivalent.
inline constexpr StatusCode kEntryCodes[] = {StatusCode::OK,
                                             StatusCode::ENTRY_KEY_NOT_FOUND,
                                             StatusCode::BUFFER_NOT_REGISTERED,
                                             StatusCode::INVALID_ARGUMENT,
                                             StatusCode::IO_ERROR,
                                             StatusCode::RESOURCE_BUSY,
                                             StatusCode::BUFFER_NOT_SUPPORTED,
                                             StatusCode::ENTRY_RETRY_ADVISED,
                                             StatusCode::ENTRY_NO_RETRY_ADVISED,
                                             StatusCode::ENTRY_DATA_NOT_EXIST,
                                             StatusCode::INTERNAL_ERROR};
inline constexpr std::size_t kResults = sizeof(std::uint32_t);
static_assert(kResults + (kv::kMaxBatchNumber + 1) / 2 <= sizeof(WriteRsp::payload));
inline void SetEntry(WriteRsp& rsp, std::size_t i, StatusCode status) noexcept
{
    std::size_t code = 0;
    while (code + 1 < std::size(kEntryCodes) && kEntryCodes[code] != status) { ++code; }
    rsp.payload[kResults + i / 2] |= static_cast<std::byte>(code << (4 * (i % 2)));
}
inline StatusCode Entry(const WriteRsp& rsp, std::size_t i) noexcept
{
    auto code = std::to_integer<unsigned>(rsp.payload[kResults + i / 2]) >> (4 * (i % 2)) & 15U;
    return code < std::size(kEntryCodes) ? kEntryCodes[code] : StatusCode::INTERNAL_ERROR;
}
StatusCode Encode(const SubBatch&, std::uintptr_t replyAddress, const CommandResources&,
                  SGEBuffer&) noexcept;

// Only read a confirmed CQE. The input image remains valid through settlement.
StatusCode Decode(const WriteRsp&, Range<IoResult>) noexcept;

}  // namespace kvclient::hostwire
