// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/dispatch.h"

namespace kv::v21 {

class BufferManager final : public Buffers, public ResponseSlots {
public:
    explicit BufferManager(Provider&);
    ~BufferManager() override;
    Status Init(const IoLimits&);
    Status Shutdown();
    const BufferLayout& Layout() const override;
    Status AllocateSGEGroup(WorkerId, OpenGroup&) override;
    Allocation AllocateSGEBuffer(OpenGroup&, Range<Reservation>) override;
    Status PayloadLimit(Command, std::size_t mtuBytes, std::size_t& ioCount) const override;
    Status Encode(const SubBatch&, const CommandMeta&, Range<const MrUse>,
                  const Reservation&) override;
    void Rollback(OpenGroup&, Range<const Reservation>) noexcept override;
    Status SealSGEGroup(OpenGroup&, SealedGroup&) override;
    void ReleaseInflightWQE() noexcept override;
    Status CheckWritersStopped(WRGroupId) const override;
    Status ReleaseWRGroup(WRGroupId) override;
    Status Associate(SlotKey, CommandRecord&&) override;
    CommandRecord Withdraw(SlotKey) override;
    bool NextPublished(std::size_t, std::size_t, std::int64_t&, ResponseView&) override;
    const CommandRecord& Lookup(SlotKey) const override;
    CommandRecord Detach(SlotKey) override;
    void MarkProcessed(SlotKey) override;

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace kv::v21
