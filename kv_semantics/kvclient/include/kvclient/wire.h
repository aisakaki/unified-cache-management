// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// Host and device share these layouts for send slots, response slots and ring progress.

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace kvclient {

// Raw transfer images only. No STL, atomics, bit fields, pointers or assumed field offsets.
// The 71-byte response is byte-addressed. It must not be read as aligned uint32_t words.
// Fixed image capacity. Only the configured prefix is available for paired slots.
inline constexpr std::size_t kSlotsPerGroup = 1024;
inline constexpr std::size_t kResponseRatio = 4;
// One command. Metadata identifies the connection, QP, IO count and signal flag.
struct SGEBuffer {
    std::byte meta[8];
    alignas(std::uint32_t) std::byte payload[4160];  // Packed KV SQE and inline entries.
};
// One response. The metadata identifies the original path and IO count for settlement.
struct WriteRsp {
    std::byte meta[9];
    std::byte payload[71];
};
// The header identifies the valid slot range and the paired response group.
struct SGEGroup {
    std::byte meta[256];
    SGEBuffer slots[kSlotsPerGroup];
};
// The header tracks the send time, valid and settled counts, and response bitmap.
struct WRGroup {
    std::byte meta[256];
    WriteRsp slots[kSlotsPerGroup];
};
// Each progress field occupies its own cache line.
struct alignas(64) RingPosition {
    std::uint64_t groupId;
};
// The consumer advances head. The producer publishes tail after filling a group.
struct RingProgress {
    RingPosition head;  // Last safe to reuse.
    RingPosition tail;  // Last published. Same value as head denotes empty.
};
static_assert(sizeof(SGEBuffer) == 4168 && offsetof(SGEBuffer, payload) == 8);
static_assert(sizeof(WriteRsp) == 80 && offsetof(WriteRsp, payload) == 9);
static_assert(sizeof(SGEGroup) == 4268288 && offsetof(SGEGroup, slots) == 256);
static_assert(sizeof(WRGroup) == 82176 && offsetof(WRGroup, slots) == 256);
static_assert(offsetof(RingPosition, groupId) == 0 && sizeof(RingPosition::groupId) == 8);
static_assert(alignof(RingProgress) == 64 && sizeof(RingProgress) == 128);
static_assert(offsetof(RingProgress, tail) == 64 && sizeof(RingPosition) == 64);
static_assert(std::is_trivially_copyable_v<SGEGroup> && std::is_trivially_copyable_v<WRGroup>);

}  // namespace kvclient
