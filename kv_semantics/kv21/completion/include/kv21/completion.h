// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/dispatch.h"

namespace kv::v21 {

class WriteRspLooper final {
public:
    WriteRspLooper(ResponseSlots&, PathControl&, Buffers&);
    ~WriteRspLooper();
    Status Start(std::size_t scanners);
    Status Stop();
    // One scanner owns each group. Status reports scanner errors, not business success.
    Status ScanOnce(std::size_t scanner);

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
