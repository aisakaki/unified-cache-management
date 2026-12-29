#include "kvclient/transport.h"
#include "scheduler/scheduler_impl.h"
#include "stubs/provider.h"

using namespace kvclient;

// Load reuses the epoch from the query's TaskResult. An unavailable explicit epoch must fail.
int main()
{
    test::Provider provider;
    Transport transport;
    ConnectionManager cm(provider, transport);
    SchedulerImpl scheduler{cm, transport, {}, {}, {}, {}, {}};
    TaskResult result{};
    if (result.epoch != kv::kInvalidEpoch) { return 1; }
    auto selected = std::make_shared<Snapshot>();
    selected->globalEpoch = 41;
    if (!cm.NotifyViewUpdate(selected).ok()) { return 2; }
    result.epoch = selected->globalEpoch;
    IoContext load;
    load.epoch = result.epoch;
    SnapshotRef out;
    if (!load.HasEpoch() || !scheduler.connections.GetSnapshot(load.epoch, out).ok() ||
        out != selected) {
        return 3;
    }

    // The stub retains only the latest snapshot. An explicit request cannot fall back to it.
    out.reset();
    auto latest = std::make_shared<Snapshot>();
    latest->globalEpoch = 42;
    if (!cm.NotifyViewUpdate(latest).ok()) { return 4; }
    if (scheduler.connections.GetSnapshot(load.epoch, out).code != StatusCode::NOT_FOUND || out) {
        return 5;
    }
    if (!scheduler.connections.GetSnapshot(kv::kInvalidEpoch, out).ok() || out != latest) {
        return 6;
    }
    if (!scheduler.connections.GetSnapshot(42, out).ok() || out != latest) { return 7; }

    auto task = std::make_shared<Task>();
    task->command = Command::Load;
    task->subTasks = {{7, {1}, {}}, {11, {0}, {}}};
    return scheduler.transport.AddSubTasks(task).code == StatusCode::RESOURCE_BUSY ? 0 : 8;
}
