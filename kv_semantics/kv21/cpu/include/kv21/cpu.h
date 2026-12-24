#pragma once
#include "kv21/lab.h"

namespace kv::v21 {
class CpuProvider final : public LabProvider {
public:
    CpuProvider();
    explicit CpuProvider(std::shared_ptr<LabControls> simulation);
    ~CpuProvider() override;
private:
    const SGEGroup* Stage(const SealedGroup&, RingBuffer&) override;
    void ReleaseRead(const SealedGroup&, RingBuffer&) override;
};
}  // namespace kv::v21
