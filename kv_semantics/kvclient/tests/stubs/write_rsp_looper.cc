// Bind one test response. Only the Transport declaration is needed here.
#include "transport/write_rsp_looper.h"
#include "provider.h"

namespace kvclient {

struct WriteRspLooperImpl {
    test::Provider& script;
    BatchRef bound;
};

WriteRspLooper::WriteRspLooper(ConnectionManager&, BufferManager&, Transport&, TransportProvider& p)
    : impl_(new WriteRspLooperImpl{dynamic_cast<test::Provider&>(p), {}})
{
}
WriteRspLooper::~WriteRspLooper() = default;

Status WriteRspLooper::Bind(SlotKey key, const BatchRef& batch)
{
    if (impl_->script.rejectBind) {
        return Status::Error(StatusCode::IO_ERROR, "injected binding error");
    }
    if (!batch || !batch->response || batch->response->wrGroupId != key.wrGroupId ||
        batch->response->slotId != key.slotId || impl_->bound) {
        return {StatusCode::INVALID_ARGUMENT, {}};
    }
    impl_->bound = batch;
    return Status::OK();
}

}  // namespace kvclient
