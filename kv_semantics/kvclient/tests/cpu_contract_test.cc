// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include "kvclient/cpu_provider.h"
#include "stubs/check_provider.h"

int main()
{
    std::unique_ptr<kvclient::TransportProvider> backend =
        std::make_unique<kvclient::CpuProvider>();
    kvclient::test::CheckProvider(*backend);
}
