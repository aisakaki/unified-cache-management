// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// Response scanners use the group and slot bitmaps to find outstanding commands. Each settled
// command returns the original QP IO count and one WQE each to the Node and instance.

#include "write_rsp_looper.h"
#include "kvclient/wire.h"
#include <array>
#include <thread>

namespace kvclient {

struct WriteRspLooperImpl {
    ConnectionManager& connections;
    BufferManager& buffers;
    Transport& transport;
    TransportProvider& provider;

    // Indexed by WRGroupId and slotId. Unbind before slot reuse. BatchSlice references keep the
    // results alive.
    std::vector<std::array<BatchRef, kSlotsPerGroup>> bindings;
    std::vector<std::int64_t> curWRGroupId;  // One cursor per scanner, initially -1.
    std::vector<std::thread> scanners;
    // Scan valid slots in this partition. Release a WRGroup only when all slots have settled and
    // are safe to reuse.
    void Run(std::size_t scanner);
    // Read an unprocessed slot through the view. IN_PROGRESS permits a timeout check
    // against SendTime but no settlement. For a received response, publish business
    // results, return credits and call MarkProcessed on this view.
    Status Settle(ResponseView&, SlotId);
    // For an unanswered command over one second after group send, mark the QP Draining and
    // request a provider QP error. Settlement still requires a response.
    Status RequestTimeout(PathId);
};

}  // namespace kvclient
