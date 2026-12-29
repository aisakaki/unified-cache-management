#include "kvclient/buffer_manager.h"
#include "kvclient/scheduler.h"
#include "kvclient/transport.h"
#include "transport/worker_impl.h"
#include "transport/write_rsp_looper.h"
#include "stubs/provider.h"

using namespace kvclient;

// Exercise the Worker's two concrete dependencies without a scheduler loop or a sender.
int main()
{
    test::Provider provider;
    Transport transport;
    ConnectionManager cm(provider, transport);
    BufferManager buffers(provider);
    WriteRspLooper responses(cm, buffers, transport, provider);
    Scheduler scheduler(cm, transport);
    WorkerQueues queues;
    InflightNodes nodes{};
    IoLimits limits{};
    auto pipeline = std::make_unique<SendPipeline>(0, limits, cm, buffers, responses, provider, transport);
    WorkerImpl worker{0, queues, nodes, scheduler, std::move(pipeline), limits.ioSendTimeout,
                      {}, {}, {}, {}, std::mt19937{1}, {}, {}};

    if (!scheduler.Start({}).ok()) { return 9; }
    worker.curTask = worker.scheduler.FrontSendTask();
    if (!worker.curTask) { return 1; }
    if (worker.scheduler.TryRetireHead(std::make_shared<Task>())) { return 2; }
    if (!worker.scheduler.TryRetireHead(worker.curTask) || worker.scheduler.FrontSendTask() ||
        !worker.curTask) { return 3; }

    auto& port = *worker.pipeline;
    const PathRequest request{10, Command::Load, std::nullopt};
    SendPipeline::Selection visit;
    if (port.HasAvailableConnection(request) || port.SelectConnection(request, visit)) { return 4; }
    if (port.GetBatchLimit(request, visit) != 0) { return 5; }
    provider.qpCredit = 1;
    if (!port.SelectConnection(request, visit)) { return 12; }
    {
        const PathRequest other{11, Command::Load, std::nullopt};
        SendPipeline::Selection rescan;
        if (!port.SelectConnection(other, rescan) || port.GetBatchLimit(other, rescan) != 1) {
            return 13;
        }
    }
    provider.qpCredit = 3;
    if (port.GetBatchLimit(request, visit) != 3) { return 14; }
    SubBatch batch{};
    batch.request = request;
    if (port.SubmitBatch(batch, {}, visit).code != StatusCode::RESOURCE_BUSY) { return 6; }
    provider.submitBusy = false;
    if (port.SubmitBatch(batch, {}, visit).code != StatusCode::CONNECTION_ERROR) { return 7; }
    for (auto reason : {FlushReason::GroupFull, FlushReason::NoPackableIoAfterRound,
                        FlushReason::InstanceWqeExhausted, FlushReason::BeforeNodeWait}) {
        if (port.Flush(reason).code != StatusCode::IO_ERROR) { return 8; }
    }
    if (!scheduler.Stop().ok()) { return 11; }
    return 0;
}
