#include "detail.h"

namespace kv::v21 {
CpuProvider::CpuProvider() : CpuProvider(nullptr) {}
CpuProvider::CpuProvider(std::shared_ptr<LabControls> controls)
    : LabProvider(Backend::CpuRoce,std::move(controls)) {}
CpuProvider::~CpuProvider() { Quiesce(); }

const SGEGroup* CpuProvider::Stage(const SealedGroup& group, RingBuffer& ring)
{
    const auto head = codec::LoadPosition(ring.host->head);
    const auto tail = codec::LoadPosition(ring.host->tail);
    const auto next = head == ring.lastSGEGroupId ? ring.firstSGEGroupId : head + ring.stride;
    if (tail == head || next != group.id) {
        ++state_->controls->pathErrors;
        return nullptr;
    }
    return group.image;
}
void CpuProvider::ReleaseRead(const SealedGroup& group, RingBuffer& ring)
{
    codec::StorePosition(ring.host->head,group.id);
}
}  // namespace kv::v21
