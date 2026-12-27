// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/wire.h"

namespace kv::v21 {

// Device-facing declarations only. No host STL containers or runtime includes.
struct AivRing {
    RingProgress* hbm;
    RingPosition* mappedHostHead;
    const SGEGroup* sendBuffer;
    WRGroup* mappedResponses;
    std::uint64_t first;
    std::uint64_t last;
    std::uint64_t stride;
    std::uint64_t consecutiveEmptyPolls;  // Per Worker, independent of the other rings.
};
struct DeviceResources {
    std::uint64_t doorbells;
    std::uint64_t qpTable;
    std::uint64_t mrTable;
};
class AivSender {
public:
    void Run(AivRing*, std::size_t count, const DeviceResources&);
private:
    // Refresh after ten empty polls. Exit after 1 ms idle across assigned rings.
    void RefreshTail(AivRing&);
    void PostGroup(const SGEGroup&, const DeviceResources&);
    void PollCQE(const DeviceResources&);
    void CopyHeadToHost(AivRing&);
};

}  // namespace kv::v21
