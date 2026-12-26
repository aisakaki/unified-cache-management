// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/completion.h"
#include <array>

namespace kv::v21 {

struct WriteRspLooper::State {
    PathControl& paths;
    Buffers& buffers;
    // Fixed before producers start. BM publication hands each group to its one scanner.
    std::vector<std::array<std::optional<CommandRecord>, kSlotsPerGroup>> bindings;
    CommandRecord* Lookup(SlotKey);
    CommandRecord Detach(SlotKey);
    void Join();
    std::vector<std::int64_t> curWRGroupId;
    void Run(std::size_t scanner);
    Status Decode(const WriteRsp&, const CommandRecord&, Range<IoResult>) const;
    Status Settle(SlotKey, const WriteRsp&, BatchRef&);
    Status CheckReclaimable(const ResponseView&) const;  // Requires evidence of no old writers.
};

}  // namespace kv::v21
