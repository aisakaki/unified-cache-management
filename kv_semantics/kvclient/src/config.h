// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include <string>
#include "kvclient/view.h"

namespace kvclient {

// Parsed once at startup, before any backend resource is allocated.
struct RuntimeConfig {
    std::string providerType{"FAKE"};
    IoLimits io{};
    ConnectionOptions connection{};
    ViewConfig view{};
};

Status ParseConfig(const kv::KvClientConfig&, RuntimeConfig&);
}  // namespace kvclient
