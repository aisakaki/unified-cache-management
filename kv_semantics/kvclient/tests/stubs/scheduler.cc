// Test-only Scheduler callbacks. Neither this file nor its callers include scheduler_impl.h.
#include "kvclient/scheduler.h"

namespace kvclient {

struct SchedulerImpl {
    TaskRef head;
    TaskRef inFlight;
};

Scheduler::Scheduler(const ConnectionManager&, Transport&) : impl_(std::make_unique<SchedulerImpl>()) {}
Scheduler::~Scheduler() = default;

// Supply one split task for the Worker and completion tests. No thread or IO is started.
Status Scheduler::Start(const kv::KvClientConfig&)
{
    impl_->head = std::make_shared<Task>();
    impl_->head->command = Command::Load;
    impl_->head->subTasks = {{10, {0}, {}}};
    impl_->inFlight = impl_->head;
    return Status::OK();
}

Status Scheduler::Stop()
{
    impl_->head.reset();
    impl_->inFlight.reset();
    return Status::OK();
}

TaskRef Scheduler::FrontSendTask() const { return impl_->head; }

bool Scheduler::TryRetireHead(const TaskRef& head)
{
    if (!head || head != impl_->head) { return false; }
    impl_->head.reset();
    return true;
}

void Scheduler::GetTasksForCompletion(std::vector<TaskRef>& tasks) const
{
    tasks.clear();
    if (impl_->inFlight) { tasks.push_back(impl_->inFlight); }
}

void Scheduler::CompleteSubTask(SubTaskRef child)
{
    if (child.owner == impl_->inFlight && child.index == 0) { impl_->inFlight.reset(); }
}

Status Scheduler::QueryAsync(std::string, const std::vector<CacheKey>&, TaskId&, const IoContext&,
                             QueryMode) { return {StatusCode::UNSUPPORTED, __func__}; }
Status Scheduler::LoadAsync(std::string, const std::vector<KVBuffer>&, TaskId&, const IoContext&)
{
    return {StatusCode::UNSUPPORTED, __func__};
}
Status Scheduler::LoadAsyncWithConsistence(std::string, const std::vector<KVBuffer>&, TaskId&,
                                          const IoContext&)
{
    return {StatusCode::UNSUPPORTED, __func__};
}
Status Scheduler::StoreAsync(std::string, const std::vector<KVBuffer>&, TaskId&, const IoContext&)
{
    return {StatusCode::UNSUPPORTED, __func__};
}
Status Scheduler::DeleteAsync(std::string, const std::vector<CacheKey>&, TaskId&, const IoContext&)
{
    return {StatusCode::UNSUPPORTED, __func__};
}
// No TaskId is registered in this shell. Check treats unknown IDs as finished.
bool Scheduler::Check(TaskId) { return true; }
Status Scheduler::Wait(TaskId, std::uint64_t, TaskResult&)
{
    return {StatusCode::UNSUPPORTED, __func__};
}
Status Scheduler::GetFinished(const std::vector<TaskId>&, std::vector<TaskResult>&)
{
    return {StatusCode::UNSUPPORTED, __func__};
}

}  // namespace kvclient
