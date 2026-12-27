// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/buffer.h"

namespace kv::v21 {

struct BufferManager::State {
    explicit State(Provider& p) : provider(p) {}
    Provider& provider;
    bool initialized{};
    std::size_t maxWqe{};
    std::size_t words{};
    std::vector<std::optional<WRGroupId>> open;  // Single producer per Worker.
    BufferLayout layout{};
    std::atomic<std::size_t> availableInflightWQE;
    std::unique_ptr<std::atomic<std::uint64_t>[]> wrGroupBitmap;
    struct HostResponseGroup {
        TimePoint sendTime{};  // Host clock retains the full epoch across wire wrap.
        std::atomic<bool> published{false};  // Allocation alone never makes slots visible.
    };
    std::unique_ptr<HostResponseGroup[]> responses;
    SGEGroup& Send(GroupId) const noexcept;
    bool IsOpen(const OpenGroup&) const noexcept;
    void ClearResponse(WRGroupId) noexcept;
    bool ConsumeInflightWQE(std::size_t, bool nonempty, bool& exhausted);
    Status ReleaseSGEGroup(WorkerId, GroupId);  // After safe head, before reusing.
    Status AllocateWRGroup(WRGroupId&);
    // Check physical capacity, shared offsets and representability before narrowing
    // any IDs into metadata. One extra group per Worker, with no extra credits.
    Status ValidateLayout(const IoLimits&) const;
};

}  // namespace kv::v21
