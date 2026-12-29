#include "connection/connection_manager_impl.h"
#include "kvclient/transport.h"
#include "stubs/provider.h"

using namespace kvclient;

// CM uses the same concrete ingress for directed probes as Scheduler uses for business IO.
int main()
{
    test::Provider provider;
    Transport transport;
    ConnectionManagerImpl cm{provider, transport, {}, {}, {}, {}, {}, {}, {}};
    NegotiatedPath path{};
    if (cm.provider.CreateConnection({}, path).code != StatusCode::UNSUPPORTED ||
        !path.qps.empty()) { return 2; }

    auto task = std::make_shared<Task>();
    task->command = Command::KeepAlive;
    task->subTasks = {{7, {}, PathId{13, 2}}};
    return cm.transport.AddSubTasks(task).code == StatusCode::RESOURCE_BUSY ? 0 : 1;
}
