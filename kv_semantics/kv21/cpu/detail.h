// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/cpu.h"
#include <deque>

namespace kv::v21 {

struct CpuProvider::State {
    struct Connection;
    struct Nic;
    struct SendTask {
        SealedGroup group;
        std::vector<std::shared_ptr<Connection>> connections;
    };
    std::unordered_map<ConnectionId, std::shared_ptr<Connection>> conns;
    std::unordered_map<std::uint64_t, std::shared_ptr<Nic>> nics;
    std::vector<std::size_t> workerToSender;
    std::vector<std::deque<SendTask>> sendTaskQueue;
    BufferLayout layout;
    void SenderLooper(std::size_t sender);
    void CQELooper(WorkerId);
    Status PostSQE(PathId, const SGEBuffer&, std::uint64_t responseAddress);
    Status RingDoorbell(PathId);
    void WriteFailure(WRGroupId wrGroup, SlotId, StatusCode);
};

}  // namespace kv::v21
