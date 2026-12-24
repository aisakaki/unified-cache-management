// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/completion.h"
#include <thread>
#include <unordered_map>

namespace kv::v21 {

struct WriteRspLooper::State {
    State(ResponseSlots& table, PathControl& cm, Buffers& bm)
        : slots(table), paths(cm), buffers(bm) {}
    ResponseSlots& slots;
    PathControl& paths;
    Buffers& buffers;
    struct Scanner {
        std::mutex owner;
        std::int64_t curWRGroupId{-1};
        std::unordered_map<WRGroupId, std::vector<BatchRef>> waitingForWriters;
    };
    std::vector<std::thread> threads;
    std::unique_ptr<Scanner[]> scanners{new Scanner[1]};
    std::size_t count{1};
    std::atomic<bool> stopping{false};
    std::atomic<StatusCode> fault{StatusCode::OK};
    Status ScanOnce(std::size_t scanner);
    void Run(std::size_t scanner);
    Status Decode(const WriteRsp&, const CommandRecord&, Range<IoResult>) const;
    Status Settle(SlotKey, const WriteRsp&);
    Status CheckReclaimable(const ResponseView&) const;  // Requires evidence of no old writers.
};

}  // namespace kv::v21
