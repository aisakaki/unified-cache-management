// One in-process copy per test exchange. No shared-memory transport or background threads.
#include "kvclient/view_manager.h"
#include <optional>

namespace kvclient {

struct LocalViewExchangeImpl {
    std::optional<SharedView> published;
};

LocalViewExchange::LocalViewExchange() : impl_(std::make_unique<LocalViewExchangeImpl>()) {}
LocalViewExchange::~LocalViewExchange() = default;

Status LocalViewExchange::Publish(const SharedView& view)
{
    impl_->published = view;
    return Status::OK();
}

Status LocalViewExchange::Read(SharedView& out)
{
    if (!impl_->published) { return Status::Error(StatusCode::NOT_FOUND, "no published view"); }
    out = *impl_->published;
    return Status::OK();
}

}  // namespace kvclient
