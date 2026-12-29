// Worker link shell. The fixture chooses the return value without any send logic.
#include "kvclient/send_pipeline.h"
#include "provider.h"

namespace kvclient {

struct SendPipelineImpl {
    test::Provider& script;
    ConnectionManager& connections;
};

SendPipeline::SendPipeline(WorkerId, const IoLimits&, ConnectionManager& cm, BufferManager&,
                           WriteRspLooper&, TransportProvider& provider, Transport&)
    : impl_(new SendPipelineImpl{dynamic_cast<test::Provider&>(provider), cm})
{
}
SendPipeline::~SendPipeline() = default;

bool SendPipeline::HasAvailableConnection(const PathRequest&) const { return false; }
bool SendPipeline::SelectConnection(const PathRequest& request, Selection& visit)
{
    return impl_->connections.SelectConnection(request, visit);
}

std::size_t SendPipeline::GetBatchLimit(const PathRequest& request, Selection& visit)
{
    return impl_->connections.SelectQP(visit, request, 16) ? visit.availableIo : 0;
}

Status SendPipeline::SubmitBatch(const SubBatch&, const BatchRef&, const Selection& visit)
{
    // Observe the chosen path at the pipeline boundary, without exposing it to Worker.
    if (visit.id.connId != 7 || visit.id.qpId != 2 || visit.availableIo != 3) {
        return {StatusCode::INVALID_ARGUMENT, {}};
    }
    return {impl_->script.submitBusy ? StatusCode::RESOURCE_BUSY : StatusCode::CONNECTION_ERROR, {}};
}

Status SendPipeline::Flush(FlushReason)
{
    return Status::Error(StatusCode::IO_ERROR, "injected flush failure");
}

}  // namespace kvclient
