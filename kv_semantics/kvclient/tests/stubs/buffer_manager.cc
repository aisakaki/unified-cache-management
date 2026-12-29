// Single-group fixture. Keep test state separate from the wire bytes.
#include "kvclient/buffer_manager.h"
#include "kvclient/wire.h"
#include "provider.h"

namespace kvclient {

struct TestResponses final : WRGroup {
    test::Provider* script{};
    PathId path{};
    std::size_t ioNum{};
    bool processed{};
};

struct BufferManagerImpl {
    test::Provider& script;
    WorkerId worker{};
    TestResponses responses{};
    bool allocated{};
    bool sealed{};
};

BufferManager::BufferManager(TransportProvider& provider)
    : impl_(new BufferManagerImpl{dynamic_cast<test::Provider&>(provider)})
{
    impl_->responses.script = &impl_->script;
}
BufferManager::~BufferManager() = default;

Status BufferManager::AllocateSGEGroup(WorkerId worker, GroupId& group)
{
    impl_->worker = worker;
    group = 7;
    return Status::OK();
}

Allocation BufferManager::AllocateSGEBuffer(GroupId group, Range<SlotKey> out)
{
    if (group != 7 || !out.data || !out.size) {
        return {{StatusCode::INVALID_ARGUMENT, {}}, 0, false};
    }
    if (impl_->script.blockSlot || impl_->allocated) {
        return {Status::Error(StatusCode::RESOURCE_BUSY, "no test slot"), 0, false};
    }
    out.data[0] = {11, 0};
    impl_->allocated = true;
    return {Status::OK(), 1, true};
}

Status BufferManager::Encode(GroupId group, SlotKey key, const SubBatch& batch, PathId path)
{
    if (group != 7 || key.wrGroupId != 11 || key.slotId || !impl_->allocated || impl_->sealed) {
        return {StatusCode::INVALID_ARGUMENT, {}};
    }
    impl_->responses.path = path;
    impl_->responses.ioNum = batch.realIoNum;
    return Status::OK();
}

void BufferManager::MarkSignaled(GroupId, SlotId) {}

Status BufferManager::SealSGEGroup(GroupId group, SealedGroup& out)
{
    if (group != 7 || !impl_->allocated || impl_->sealed) {
        return {StatusCode::INVALID_ARGUMENT, {}};
    }
    out.worker_ = impl_->worker;
    out.id_ = group;
    out.wrGroupId_ = 11;
    out.slotCount_ = 1;
    impl_->sealed = true;
    return Status::OK();
}

bool BufferManager::NextWRGroup(std::size_t scanner, std::size_t count, std::int64_t& cursor,
                                ResponseView& out)
{
    if (!impl_->sealed || count == 0 || scanner != 11 % count) { return false; }
    cursor = 11;
    out.id_ = 11;
    out.group_ = &impl_->responses;
    return true;
}

std::size_t ResponseView::SlotCount() const noexcept { return 1; }
std::size_t ResponseView::ResponseCount() const noexcept { return IsProcessed(0) ? 1 : 0; }
TimePoint ResponseView::SendTime() const noexcept { return TimePoint{} + std::chrono::seconds{1}; }

bool ResponseView::IsProcessed(SlotId slot) const noexcept
{
    return slot == 0 && static_cast<const TestResponses*>(group_)->processed;
}

Status ResponseView::ReadResponse(SlotId slot, PathId& path, std::size_t& ioNum,
                                  Range<IoResult> results) const
{
    if (slot != 0) { return {StatusCode::INVALID_ARGUMENT, {}}; }
    const auto& response = *static_cast<const TestResponses*>(group_);
    path = response.path;
    if (!response.script->responseReady) { return {StatusCode::IN_PROGRESS, {}}; }
    ioNum = response.ioNum;
    if (results.size) { results.data[0].code = StatusCode::IO_ERROR; }
    return Status::OK();
}

void ResponseView::MarkProcessed(SlotId slot) noexcept
{
    if (slot == 0) { static_cast<TestResponses*>(group_)->processed = true; }
}

}  // namespace kvclient
