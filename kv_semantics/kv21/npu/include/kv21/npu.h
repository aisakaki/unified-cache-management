#pragma once
#include "kv21/lab.h"

namespace kv::v21 {
class NpuProvider final : public LabProvider {
public:
    NpuProvider();
    explicit NpuProvider(std::shared_ptr<LabControls> simulation);
    ~NpuProvider() override;
private:
    const SGEGroup* Stage(const SealedGroup&, RingBuffer&) override;
    void ReleaseRead(const SealedGroup&, RingBuffer&) override;
};
}  // namespace kv::v21
