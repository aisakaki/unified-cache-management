// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/pipeline.h"

namespace kv::v21 {

struct SendPipeline::State {
    State(WorkerId id, const IoLimits& options, PathControl& cm, Buffers& bm,
          ResponseSlots& slots, Provider& device)
        : worker(id), limits(options), paths(cm), buffers(bm), bindings(slots), provider(device)
    {
        pending.reserve(kSlotsPerGroup);
    }
    WorkerId worker;
    IoLimits limits;
    PathControl& paths;
    Buffers& buffers;
    ResponseSlots& bindings;
    Provider& provider;
    std::optional<OpenGroup> curSGEGroup;
    std::vector<Reservation> pending;
    FlushReport report;  // All fallible vector growth precedes credit acquisition.
    std::vector<Buffer> regions;
    std::vector<MrUse> resolved;
    Status PrepareCommand(const SelectedPath&, const SubBatch&, const BatchRef&);
    void UndoLast(Reservation&, QpDebit&&) noexcept;
    FlushReport RevertUnpublishedGroup();
};

}  // namespace kv::v21
