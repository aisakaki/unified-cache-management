#include "detail.h"
#include <cstring>
#include <new>

namespace kv::v21 {
NpuProvider::NpuProvider() : NpuProvider(nullptr) {}
NpuProvider::NpuProvider(std::shared_ptr<LabControls> controls)
    : LabProvider(Backend::NpuRoce,std::move(controls)) {}
NpuProvider::~NpuProvider() { Quiesce(); }

const SGEGroup* NpuProvider::Stage(const SealedGroup& group, RingBuffer& ring)
{
    // A sender models one ordered stream. No emulation of Ascend cache instructions.
    auto& device = state_->device[group.worker];
    auto& stats = *state_->controls;
    if (device.blocked) return nullptr;
    const auto head = codec::LoadPosition(ring.device->head);
    const auto next = head == ring.lastSGEGroupId ? ring.firstSGEGroupId : head + ring.stride;
    const auto transfer = ++stats.h2d;
    if (stats.failH2DAt == transfer || next != group.id) {
        device.blocked = true;  // Fail closed until teardown. Never jump over the missing image.
        return nullptr;
    }
    auto* base = static_cast<std::byte*>(state_->layout.mirrorAddr.deviceAddr);
    auto* image = ::new (base + group.id*sizeof(SGEGroup)) SGEGroup;
    const auto sourceId = group.id;
    std::memcpy(image,group.image,sizeof(*image));
    codec::StorePosition(ring.device->tail,sourceId);
    ++stats.tailCopies;
    return codec::LoadPosition(ring.device->tail)==sourceId ? image : nullptr;
}

void NpuProvider::ReleaseRead(const SealedGroup& group, RingBuffer& ring)
{
    if (!state_->device[group.worker].blocked) {
        codec::StorePosition(ring.device->head,group.id);
        codec::StorePosition(ring.host->head,codec::LoadPosition(ring.device->head));
        ++state_->controls->headCopies;
    } else {
        // Failed groups were never made visible to a device. Only this host model
        // can prove no more reads; keep the simulated device cursor at the hole.
        codec::StorePosition(ring.host->head,group.id);
    }
}
}  // namespace kv::v21
