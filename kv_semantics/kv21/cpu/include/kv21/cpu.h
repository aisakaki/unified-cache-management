// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/provider.h"

namespace kv::v21 {

struct LabControls;  // Opaque, available only in the Host reference build.

class CpuProvider final : public Provider {
public:
    CpuProvider();
    explicit CpuProvider(std::shared_ptr<LabControls> simulation);
    ~CpuProvider() override;
    Status Init(const IoLimits&, const ConnectionOptions&) override;
    Status Start(const BufferLayout&) override;
    Status Quiesce() override;
    Status Shutdown() override;
    Status CreateConnection(const ConnectionSpec&, NegotiatedPath&) override;
    Status DeleteConnection(ConnectionId) override;
    Status PollQPEvent(QpEvent&) override;
    Status RequestQPError(PathId) override;
    Status CheckWritersStopped(WRGroupId wrGroupId) const override;
    Status Malloc(std::size_t, MemType, MemAddr&) override;
    Status Free(MemType, MemAddr&) override;
    Status RegisterRegions(Range<const MemoryRegion>, std::vector<RegisteredMemory>&,
                           std::vector<RegistrationOutcome>&) override;
    Status UnregisterRegions(Range<const RegisteredMemory>, std::vector<RegistrationOutcome>&) override;
    Status ResolveMemory(const SelectedPath&, Range<const Buffer>, Range<MrUse>) const override;
    Status AsyncSend(const SealedGroup&, const MemAddr&, const MemAddr&) noexcept override;

private:
    friend struct LabControls;  // QP event injection stays outside the Provider API.
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
