// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include "kvclient/npu_provider.h"
#include "provider/npu/device.h"
#include "stubs/check_provider.h"

int main()
{
    std::unique_ptr<kvclient::TransportProvider> backend =
        std::make_unique<kvclient::NpuProvider>();
    kvclient::test::CheckProvider(*backend);
    kvclient::AivSender sender;
    sender.Run(nullptr, 0, {});
}
