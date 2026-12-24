// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace kv::v21 {

// Raw transfer images only. No STL, atomics, bit fields, pointers or assumed field offsets.
// The 71-byte response is byte-addressed. It must not be read as aligned uint32_t words.
inline constexpr std::size_t kSlotsPerGroup = 1024;
inline constexpr std::size_t kResponseRatio = 4;
struct SGEBuffer {
    std::byte meta[8];
    std::byte payload[4160];
};
struct WriteRsp {
    std::byte meta[9];
    std::byte payload[71];
};
struct SGEGroup {
    std::byte meta[256];
    SGEBuffer slots[kSlotsPerGroup];
};
struct WRGroup {
    std::byte meta[256];
    WriteRsp slots[kSlotsPerGroup];
};
struct alignas(64) RingPosition {
    std::uint64_t groupId;
};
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

}  // namespace kv::v21
