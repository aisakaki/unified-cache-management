#pragma once
#include "kv21/npu.h"
#include "../lab/state.h"
#include "device.h"

namespace kv::v21 {

struct NpuProvider::State final : LabProvider {
    explicit State(std::shared_ptr<LabControls> controls)
        : LabProvider(Backend::NpuRoce, std::move(controls)) {}
    const SGEGroup* Stage(const SealedGroup&, RingBuffer&) override;
    void ReleaseRead(const SealedGroup&, RingBuffer&, bool consumed) override;
};

}  // namespace kv::v21
