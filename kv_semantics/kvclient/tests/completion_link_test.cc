#include "kvclient/buffer_manager.h"
#include "kvclient/scheduler.h"
#include "kvclient/transport.h"
#include "transport/completion_looper.h"
#include "transport/write_rsp_looper_impl.h"
#include "stubs/provider.h"

using namespace kvclient;

// Verify separate command accounting and SubTask callbacks through the concrete references.
int main()
{
    test::Provider provider;
    Transport transport;
    ConnectionManager cm(provider, transport);
    BufferManager buffers(provider);
    Scheduler scheduler(cm, transport);
    WriteRspLooperImpl responses{cm, buffers, transport, provider, {}, {}, {}};
    CompletionLooper completion{scheduler};

    // Read a pending slot, then a confirmed error on the same original path.
    GroupId group{};
    SlotKey key{};
    if (!buffers.AllocateSGEGroup(0, group).ok() ||
        buffers.AllocateSGEBuffer(group, {&key, 1}).allocated != 1) { return 8; }
    SubBatch batch{};
    batch.realIoNum = 1;
    if (!buffers.Encode(group, key, batch, {3, 2}).ok()) { return 9; }
    SealedGroup sealed;
    if (!buffers.SealSGEGroup(group, sealed).ok()) { return 10; }
    ResponseView view;
    std::int64_t cursor = -1;
    if (!buffers.NextWRGroup(0, 1, cursor, view) || view.Id() != key.wrGroupId ||
        view.SlotCount() != 1 || view.SendTime() == TimePoint{}) { return 11; }
    PathId path{};
    std::size_t ioNum{};
    IoResult result{};
    const auto read = [&] { return view.ReadResponse(key.slotId, path, ioNum, {&result, 1}); };
    if (read().code != StatusCode::IN_PROGRESS || view.IsProcessed(key.slotId) ||
        view.ResponseCount() || path.connId != 3 || path.qpId != 2) { return 12; }
    provider.responseReady = true;
    if (!read().ok() || result.code != StatusCode::IO_ERROR || ioNum != 1) { return 13; }
    if (!transport.AddNodeWQE(10, group, 1).ok()) { return 1; }
    transport.GroupSealed(sealed.Worker(), sealed.Id());
    if (!responses.transport.ReduceNodeWQE(10, 1).ok()) { return 2; }
    if (responses.transport.ReduceNodeWQE(10, 1).ok()) { return 3; }

    view.MarkProcessed(key.slotId);
    if (!view.IsProcessed(key.slotId) || view.ResponseCount() != 1) { return 14; }
    view.MarkProcessed(key.slotId);
    if (view.ResponseCount() != 1) { return 15; }

    // Retirement drops the queue head. The completion scan still sees the original task.
    if (!scheduler.Start({}).ok()) { return 4; }
    auto parent = scheduler.FrontSendTask();
    if (!parent || parent->subTasks.size() != 1 || !scheduler.TryRetireHead(parent) ||
        scheduler.FrontSendTask()) { return 5; }
    std::vector<TaskRef> tasks;
    completion.scheduler.GetTasksForCompletion(tasks);
    if (tasks.size() != 1 || tasks.front() != parent) { return 6; }

    // Only the matching parent and child index complete the stub's single pending task.
    completion.scheduler.CompleteSubTask({std::make_shared<Task>(), 0});
    completion.scheduler.CompleteSubTask({parent, 1});
    completion.scheduler.GetTasksForCompletion(tasks);
    if (tasks.size() != 1 || tasks.front() != parent) { return 16; }
    completion.scheduler.CompleteSubTask({tasks.front(), 0});
    completion.scheduler.GetTasksForCompletion(tasks);
    if (!tasks.empty()) { return 7; }
    return scheduler.Stop().ok() ? 0 : 17;
}
