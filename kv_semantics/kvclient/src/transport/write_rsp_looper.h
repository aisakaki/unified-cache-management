// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// WriteRspLooper owns the response slot bindings. Scanners settle device responses and provider
// errors in the same slots, then publish batch results for CompletionLooper.

#include "kvclient/dispatch.h"

namespace kvclient {

class BufferManager;
class Transport;
struct WriteRspLooperImpl;

class WriteRspLooper final {
public:
    // Borrow path, buffer and Node accounting services and the provider for timeout handling.
    WriteRspLooper(ConnectionManager&, BufferManager&, Transport&, TransportProvider&);
    // Release the bindings after scanning stops.
    ~WriteRspLooper();
    // Assign each WRGroup to a single scanner by WRGroupId modulo the scanner count.
    Status Start(std::size_t scanners);
    // Join the scanners before releasing response storage.
    Status Stop();
    // Associate a business command with (wrGroupId, slotId) before submission. KeepAlive needs
    // no batch context.
    Status Bind(SlotKey, const BatchRef&);

private:
    std::unique_ptr<WriteRspLooperImpl> impl_;
};

}  // namespace kvclient
