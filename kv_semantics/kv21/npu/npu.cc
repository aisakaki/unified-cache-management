#include "detail.h"
#include <cstring>
#include <new>

namespace kv::v21 {
NpuProvider::NpuProvider() : NpuProvider(nullptr) {}
NpuProvider::NpuProvider(std::shared_ptr<LabControls> controls)
    : state_(std::make_unique<State>(std::move(controls))) {}
NpuProvider::~NpuProvider() { Quiesce(); }

Status NpuProvider::Init(const IoLimits& limits, const ConnectionOptions& opts)
{
    return state_->Init(limits, opts);
}
Status NpuProvider::Start(const BufferLayout& layout) { return state_->Start(layout); }
Status NpuProvider::Quiesce() { return state_->Quiesce(); }
Status NpuProvider::Shutdown() { return state_->Shutdown(); }
Status NpuProvider::CreateConnection(const ConnectionSpec& spec, NegotiatedPath& out)
{
    return state_->CreateConnection(spec, out);
}
Status NpuProvider::DeleteConnection(ConnectionId id) { return state_->DeleteConnection(id); }
Status NpuProvider::RequestQPError(PathId path) { return state_->RequestQPError(path); }
Status NpuProvider::PollQPEvent(QpEvent& event) { return state_->PollQPEvent(event); }
Status NpuProvider::CheckWritersStopped(WRGroupId id) const { return state_->CheckWritersStopped(id); }
Status NpuProvider::Malloc(std::size_t bytes, MemType type, MemAddr& out)
{
    return state_->Malloc(bytes, type, out);
}
Status NpuProvider::Free(MemType type, MemAddr& address) { return state_->Free(type, address); }
Status NpuProvider::RegisterRegions(Range<const MemoryRegion> regions, std::vector<RegisteredMemory>& out,
                                    std::vector<RegistrationOutcome>& details)
{
    return state_->RegisterRegions(regions, out, details);
}
Status NpuProvider::UnregisterRegions(Range<const RegisteredMemory> regions,
                                      std::vector<RegistrationOutcome>& details)
{
    return state_->UnregisterRegions(regions, details);
}
Status NpuProvider::ResolveMemory(const SelectedPath& path, Range<const Buffer> buffers,
                                  Range<MrUse> out) const
{
    return state_->ResolveMemory(path, buffers, out);
}
Status NpuProvider::AsyncSend(const SealedGroup& group, const MemAddr& mirror, const MemAddr& share) noexcept
{
    return state_->AsyncSend(group, mirror, share);
}

Status LabControls::InjectEvent(NpuProvider& provider, QpEvent event)
{
    return provider.state_->InjectEvent(event);
}

const SGEGroup* NpuProvider::State::Stage(const SealedGroup& group, RingBuffer& ring)
{
    // A sender models one ordered stream. No emulation of Ascend cache instructions.
    auto& device = state_->device[group.worker];
    auto& stats = *state_->controls;
    if (device.blocked) return nullptr;
    // The copy stream may be ahead of the kernel. Only the preceding publication
    // determines the next tail. Host ring ownership prevents overtaking head.
    const auto tail = codec::LoadPosition(ring.device->tail);
    const auto next = tail == ring.lastSGEGroupId ? ring.firstSGEGroupId : tail + ring.stride;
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

void NpuProvider::State::ReleaseRead(const SealedGroup& group, RingBuffer& ring, bool consumed)
{
    if (consumed) {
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
