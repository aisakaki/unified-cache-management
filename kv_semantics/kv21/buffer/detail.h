// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/buffer.h"

namespace kv::v21 {

struct BufferManager::State {
    Provider& provider;
    BufferLayout layout;
    std::atomic<std::size_t> availableInflightWQE;
    std::unique_ptr<std::atomic<std::uint64_t>[]> wrGroupBitmap;
    struct HostResponseGroup {
        std::atomic<bool> published{false};  // Allocation alone never makes slots visible.
        std::vector<std::optional<CommandRecord>> bindings;
    };
    std::unique_ptr<HostResponseGroup[]> responses;
    Status ConsumeInflightWQE(std::size_t);
    Status ReleaseSGEGroup(WorkerId, GroupId);  // After safe head, before reusing.
    Status AllocateWRGroup(WRGroupId&);
    // Check physical capacity, shared offsets and representability before narrowing
    // any IDs into metadata. No implicit extra groups or wraparound.
    Status ValidateLayout(const IoLimits&) const;
};

}  // namespace kv::v21
