// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/dispatch.h"

namespace kv::v21 {

class WriteRspLooper final : public ResponseSlots {
public:
    WriteRspLooper(PathControl&, Buffers&, NodeCredits&, Provider&);
    ~WriteRspLooper() override;
    // Start after buffer layout is ready. Stop after producers have drained or withdrawn.
    // A busy stop keeps the scanners alive and preserves the original bindings.
    Status Start(std::size_t scanners);
    Status Stop();
    // Only the producer owning this reservation may bind or withdraw before publication.
    Status Associate(SlotKey, CommandRecord&&, QpDebit*&) override;
    CommandRecord WithdrawDraft(SlotKey) override;
    // One scanner owns each group. Status reports scanner errors, not business success.
    Status ScanOnce(std::size_t scanner);

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
