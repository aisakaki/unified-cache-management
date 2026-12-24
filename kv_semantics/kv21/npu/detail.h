// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/npu.h"
#include "device.h"
#include <list>

namespace kv::v21 {

struct NpuProvider::State {
    struct Connection;
    struct Stream;
    struct Transfer {
        SealedGroup group;
        GroupId tailSource;  // Independent stable source until stream copy completes.
        std::vector<std::shared_ptr<Connection>> connections;
    };
    std::unordered_map<ConnectionId, std::shared_ptr<Connection>> conns;
    std::vector<std::shared_ptr<Stream>> streams;
    std::list<Transfer> transfers;
    std::vector<std::size_t> workerToCore;
    BufferLayout layout;
    Status MapCommunicationResources(Connection&);
    Status CopyGroupAsync(Stream&, const Transfer&);
    // Same stream and stable 64-bit source. Publication requires successful H2D.
    // A failed copy blocks subsequent tail publication on this ring. Recovery is open.
    Status CopyTailAfterGroup(Stream&, const Transfer&);
    void OnTransferError(const Transfer&, StatusCode);
    void WriteFailure(WRGroupId wrGroup, SlotId, StatusCode);
};

}  // namespace kv::v21
