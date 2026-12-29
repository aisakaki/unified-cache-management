// Link the actual inline SDK forwards without starting any production services.
#include "instance.h"

namespace kvclient {

Instance::Instance(std::unique_ptr<TransportProvider> provider, std::unique_ptr<LocalViewExchange> exchange)
    : provider_(std::move(provider)), exchange_(std::move(exchange)), buffers_(*provider_),
      connections_(*provider_, transport_), views_(exchange_.get()), scheduler_(connections_, transport_)
{
}
Instance::~Instance() = default;
Status Instance::Init(const kv::KvClientConfig& config) { return scheduler_.Start(config); }
Status Instance::Shutdown() { return scheduler_.Stop(); }

}  // namespace kvclient
