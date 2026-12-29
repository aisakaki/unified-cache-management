#include "kvclient/buffer_manager.h"
#include "kvclient/transport.h"
#include "transport/send_pipeline_impl.h"
#include "transport/write_rsp_looper.h"
#include "stubs/provider.h"

using namespace kvclient;

// Inspect each dependency independently. These calls do not implement SubmitBatch.
int main()
{
    test::Provider provider;
    Transport transport;
    ConnectionManager cm(provider, transport);
    BufferManager buffers(provider);
    WriteRspLooper responses(cm, buffers, transport, provider);
    SendPipelineImpl pipeline{0, {}, cm, buffers, responses, provider, transport, {}};

    const PathRequest request{10, Command::Load, std::nullopt};
    SendPipeline::Selection selection;
    provider.qpCredit = 1;
    if (!pipeline.connections.SelectConnection(request, selection)) { return 1; }
    provider.qpCredit = 0;
    SendPipeline::Selection retry;
    if (pipeline.connections.SelectConnection(request, retry)) { return 13; }
    if (pipeline.connections.SelectQP(selection, request, 16)) { return 2; }
    provider.qpCredit = 3;
    if (pipeline.connections.SelectQP(retry, request, 16)) { return 12; }
    {
        const PathRequest other{11, Command::Load, std::nullopt};
        SendPipeline::Selection rescan;
        if (!pipeline.connections.SelectConnection(other, rescan) ||
            !pipeline.connections.SelectQP(rescan, other, 16)) { return 14; }
    }
    if (!pipeline.connections.SelectQP(selection, request, 16)) { return 3; }

    GroupId group{};
    SealedGroup sealed;
    if (!buffers.AllocateSGEGroup(pipeline.worker, group).ok()) { return 15; }
    if (buffers.SealSGEGroup(group, sealed).ok()) { return 16; }
    SlotKey keys[2]{{0, 9}, {0, 9}};
    provider.blockSlot = true;
    auto blocked = buffers.AllocateSGEBuffer(group, {keys, 2});
    if (blocked.status.code != StatusCode::RESOURCE_BUSY || blocked.allocated ||
        keys[0].slotId != 9) { return 4; }
    provider.blockSlot = false;
    auto result = buffers.AllocateSGEBuffer(group, {keys, 2});
    const auto slot = keys[0];
    if (!result.status.ok() || result.allocated != 1 || !result.exhaustedWqe ||
        slot.wrGroupId != 11 || slot.slotId != 0 || keys[1].slotId != 9) { return 5; }
    SubBatch batch{};
    batch.request = request;
    batch.realIoNum = 1;
    if (!buffers.Encode(group, slot, batch, {7, 2}).ok()) { return 17; }
    buffers.MarkSignaled(group, slot.slotId);

    auto ctx = std::make_shared<SubBatchContext>();
    ctx->response = slot;
    provider.rejectBind = true;
    if (pipeline.responses.Bind(slot, ctx).code != StatusCode::IO_ERROR) { return 6; }
    provider.rejectBind = false;
    if (!pipeline.responses.Bind(slot, ctx).ok()) { return 7; }
    std::weak_ptr<SubBatchContext> bound = ctx;
    ctx.reset();
    if (bound.expired()) { return 8; }

    if (!pipeline.transport.AddNodeWQE(request.node, group, 1).ok()) { return 9; }
    if (!buffers.SealSGEGroup(group, sealed).ok() || sealed.Id() != group ||
        sealed.Worker() != pipeline.worker || sealed.SlotCount() != 1 ||
        sealed.ResponseGroupId() != slot.wrGroupId) { return 18; }
    pipeline.transport.GroupSealed(pipeline.worker, group);
    SealedGroup duplicate;
    if (buffers.SealSGEGroup(group, duplicate).ok()) { return 19; }
    // The provider boundary is callable but cannot report an actual submission.
    MemAddr memory{};
    if (pipeline.provider.Malloc(64, MemType::Mirror, memory).code != StatusCode::UNSUPPORTED ||
        memory.hostAddr || memory.deviceAddr) { return 11; }
    if (pipeline.provider.AsyncSend(sealed, {}, {}).code != StatusCode::UNSUPPORTED) {
        return 10;
    }
    return 0;
}
