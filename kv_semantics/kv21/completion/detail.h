// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/completion.h"

namespace kv::v21 {

struct WriteRspLooper::State {
    ResponseSlots& slots;
    PathControl& paths;
    Buffers& buffers;
    std::vector<std::int64_t> curWRGroupId;
    void Run(std::size_t scanner);
    Status Decode(const WriteRsp&, const CommandRecord&, Range<IoResult>) const;
    Status Settle(SlotKey, const WriteRsp&);
    Status CheckReclaimable(const ResponseView&) const;  // Requires evidence of no old writers.
};

}  // namespace kv::v21
