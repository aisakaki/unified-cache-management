#include "detail.h"

namespace kv::v21 {
CpuProvider::CpuProvider() : CpuProvider(nullptr) {}
CpuProvider::CpuProvider(std::shared_ptr<LabControls> controls)
    : state_(std::make_unique<State>(std::move(controls))) {}
CpuProvider::~CpuProvider() { Quiesce(); }

Status CpuProvider::Init(const IoLimits& limits, const ConnectionOptions& opts)
{
    return state_->Init(limits, opts);
}
Status CpuProvider::Start(const BufferLayout& layout) { return state_->Start(layout); }
Status CpuProvider::Quiesce() { return state_->Quiesce(); }
Status CpuProvider::Shutdown() { return state_->Shutdown(); }
Status CpuProvider::CreateConnection(const ConnectionSpec& spec, NegotiatedPath& out)
{
    return state_->CreateConnection(spec, out);
}
Status CpuProvider::DeleteConnection(ConnectionId id) { return state_->DeleteConnection(id); }
Status CpuProvider::RequestQPError(PathId path) { return state_->RequestQPError(path); }
Status CpuProvider::PollQPEvent(QpEvent& event) { return state_->PollQPEvent(event); }
Status CpuProvider::CheckWritersStopped(WRGroupId id) const { return state_->CheckWritersStopped(id); }
Status CpuProvider::Malloc(std::size_t bytes, MemType type, MemAddr& out)
{
    return state_->Malloc(bytes, type, out);
}
Status CpuProvider::Free(MemType type, MemAddr& address) { return state_->Free(type, address); }
Status CpuProvider::RegisterRegions(Range<const MemoryRegion> regions, std::vector<RegisteredMemory>& out,
                                    std::vector<RegistrationOutcome>& details)
{
    return state_->RegisterRegions(regions, out, details);
}
Status CpuProvider::UnregisterRegions(Range<const RegisteredMemory> regions,
                                      std::vector<RegistrationOutcome>& details)
{
    return state_->UnregisterRegions(regions, details);
}
Status CpuProvider::ResolveMemory(const SelectedPath& path, Range<const Buffer> buffers,
                                  Range<MrUse> out) const
{
    return state_->ResolveMemory(path, buffers, out);
}
Status CpuProvider::AsyncSend(const SealedGroup& group, const MemAddr& mirror, const MemAddr& share) noexcept
{
    return state_->AsyncSend(group, mirror, share);
}

Status LabControls::InjectEvent(CpuProvider& provider, QpEvent event)
{
    return provider.state_->InjectEvent(event);
}

const SGEGroup* CpuProvider::State::Stage(const SealedGroup& group, RingBuffer& ring)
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
void CpuProvider::State::ReleaseRead(const SealedGroup& group, RingBuffer& ring, bool)
{
    codec::StorePosition(ring.host->head,group.id);
}
}  // namespace kv::v21
