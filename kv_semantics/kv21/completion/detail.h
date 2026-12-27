// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/completion.h"
#include <array>
#include <thread>
#include <unordered_map>

namespace kv::v21 {

struct WriteRspLooper::State {
    State(PathControl& cm, Buffers& bm, NodeCredits& nc, Provider& device)
        : paths(cm), buffers(bm), nodes(nc), provider(device) {}
    PathControl& paths;
    Buffers& buffers;
    NodeCredits& nodes;
    Provider& provider;
    Status RequestTimeout(SlotKey);
    // Fixed before producers start. BM publication hands each group to its one scanner.
    std::vector<std::array<std::optional<CommandRecord>, kSlotsPerGroup>> bindings;
    CommandRecord* Lookup(SlotKey);
    CommandRecord Detach(SlotKey);
    void Join();
    struct Scanner {
        std::mutex owner;
        std::int64_t curWRGroupId{-1};
        std::unordered_map<WRGroupId, std::vector<BatchRef>> waitingForWriters;
    };
    std::vector<std::thread> threads;
    std::unique_ptr<Scanner[]> scanners;
    std::size_t count{};
    std::atomic<bool> stopping{false};
    std::atomic<StatusCode> fault{StatusCode::OK};
    Status ScanOnce(std::size_t scanner);
    void Run(std::size_t scanner);
    Status Decode(const WriteRsp&, const CommandRecord&, Range<IoResult>) const;
    Status Settle(SlotKey, const WriteRsp&, BatchRef&);
    Status CheckReclaimable(const ResponseView&) const;  // Requires evidence of no old writers.
};

}  // namespace kv::v21
