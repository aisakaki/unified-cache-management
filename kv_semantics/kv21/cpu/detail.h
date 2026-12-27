#pragma once
#include "kv21/cpu.h"
#include "../lab/state.h"

namespace kv::v21 {

struct CpuProvider::State final : LabProvider {
    explicit State(std::shared_ptr<LabControls> controls)
        : LabProvider(Backend::CpuRoce, std::move(controls)) {}
    const SGEGroup* Stage(const SealedGroup&, RingBuffer&) override;
    void ReleaseRead(const SealedGroup&, RingBuffer&, bool consumed) override;
};

}  // namespace kv::v21
