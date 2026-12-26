// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/pipeline.h"

namespace kv::v21 {

struct SendPipeline::State {
    WorkerId worker;
    IoLimits limits;
    PathControl& paths;
    Buffers& buffers;
    ResponseSlots& bindings;
    Provider& provider;
    // Only the corresponding WorkerLooper may query, submit, cancel or flush.
    struct Selection {
        PathRequest request;
        SelectedPath path;  // CM connection pin and connection-local QP index.
        std::size_t limit;
    };
    std::optional<Selection> selection;
    std::optional<OpenGroup> curSGEGroup;  // Handle only. Buffers owns both groups.
    std::vector<Reservation> pending;
    FlushReport report;
    std::vector<Buffer> regions;
    std::vector<MrUse> resolved;
    Status PrepareCommand(const SelectedPath&, const SubBatch&, const BatchRef&);
    void UndoLast(Reservation&, QpDebit&&) noexcept;
    FlushReport RevertUnpublishedGroup();
};

}  // namespace kv::v21
