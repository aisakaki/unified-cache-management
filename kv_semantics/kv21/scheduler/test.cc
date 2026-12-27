#include "kv21/scheduler.h"
#include <cassert>
#include <future>
#include <stdexcept>
using namespace kv;
using namespace kv::v21;
namespace {
struct Routing : Routes {
    Status RouteKeys(KvnsId, Range<const ResolvedKey> keys, std::vector<NodeId>& ids) const override
    {
        for (std::size_t i=0;i<keys.size;++i) ids.push_back(10+i%2);
        return Status::OK();
    }
};
struct Stub : InstanceServices, SnapshotSource, TransportIngress {
    SchedulerEvents* events{};
    bool partial{};
    std::atomic<bool> defer{false};
    std::promise<TaskRef> deferred;
    std::atomic<int> dispatches{};
    Status Start(const KvClientConfig&,SchedulerEvents& sink) override {events=&sink;return Status::OK();}
    Status Stop() override {events=nullptr;return Status::OK();}
    Status GetSnapshot(std::uint64_t epoch,SnapshotRef& out) const override
    {
        if (epoch!=0 && epoch!=kInvalidEpoch) return {StatusCode::NOT_FOUND,{}};
        auto s=std::make_shared<Snapshot>();
        s->globalEpoch=0;
        s->router=std::make_shared<Routing>();
        out=s;
        return Status::OK();
    }
    Status AddSubTasks(const TaskRef& t,Range<EnqueueOutcome> results) override
    {
        ++dispatches;
        assert(events->FrontSendTask()==t);
        if (defer.exchange(false)) {
            assert(results.size==1);
            results.data[0].status=Status::OK();
            t->subTasks[0]->deferredError=true;
            deferred.set_value(t);
            return Status::OK();
        }
        for(std::size_t i=results.size;i--;) {
            if (partial && i==1) {results.data[i].status={StatusCode::IO_ERROR,{}};continue;}
            auto& sub=*t->subTasks[i];
            results.data[i].status=Status::OK();
            for(auto pos:sub.originalIndices) {
                t->result.entryStatus[pos]=Status::OK();
                if(t->result.queryResult) t->result.queryResult->exists[pos]=1;
            }
            sub.registrationClosed=true;
            events->CompleteSubTask({t,i});
            events->CompleteSubTask({t,i});
        }
        assert(!events->TryRetireHead(t));  // still dispatching
        return {partial?StatusCode::PARTIAL_FAILED:StatusCode::OK,{}};
    }
};
struct Memory : Provider {
    Status Unsupported() const {return {StatusCode::UNSUPPORTED,{}};}
    Status Init(const IoLimits&,const ConnectionOptions&) override {return Unsupported();}
    Status Start(const BufferLayout&) override {return Unsupported();}
    Status Quiesce() override {return Unsupported();}
    Status Shutdown() override {return Unsupported();}
    Status CreateConnection(const ConnectionSpec&,NegotiatedPath&) override {return Unsupported();}
    Status DeleteConnection(ConnectionId) override {return Unsupported();}
    Status RequestQPError(PathId) override {return Unsupported();}
    Status PollQPEvent(QpEvent&) override {return Unsupported();}
    Status CheckWritersStopped(WRGroupId) const override {return Unsupported();}
    Status Malloc(std::size_t,MemType,MemAddr&) override {return Unsupported();}
    Status Free(MemType,MemAddr&) override {return Unsupported();}
    Status RegisterRegions(Range<const MemoryRegion> r,std::vector<RegisteredMemory>& out,
                           std::vector<RegistrationOutcome>&) override
    {
        if(r.size!=1 || held) return Unsupported();
        held=true;
        out.push_back({*r.data,77,1});
        return Status::OK();
    }
    Status UnregisterRegions(Range<const RegisteredMemory> r,std::vector<RegistrationOutcome>&) override
    {
        if(!held || r.size!=1 || r.data->handle!=77) return Unsupported();
        held=false;
        return Status::OK();
    }
    Status ResolveMemory(const SelectedPath&,Range<const Buffer>,Range<MrUse>) const override {return Unsupported();}
    Status AsyncSend(const SealedGroup&,const MemAddr&,const MemAddr&) noexcept override {return Unsupported();}
    bool held{};
};
}
int main()
{
    Stub stub;
    Memory memory;
    Scheduler scheduler(stub,stub,stub,memory);
    KvClient& c=scheduler;
    KvClientConfig cfg;
    cfg.defaultWaitTimeoutMs=3000;
    assert(c.Init(cfg).ok());
    IoContext ctx{};
    TaskId id{};
    TaskResult result;
    std::vector<CacheKey> keys(3);
    assert(c.QueryAsync("tenant",keys,id,ctx).ok() && ctx.epoch==0);
    assert(c.Wait(id,0,result).ok() && result.queryResult->matchedKeyCount==3);
    assert(c.Check(id) && c.Wait(id,0,result).code==StatusCode::TASK_NOT_FOUND);
    ctx.epoch=1ULL<<32;
    assert(c.QueryAsync("tenant",keys,id,ctx).code==StatusCode::NOT_FOUND && id==0);
    ctx.epoch=0;
    stub.partial=true;
    assert(c.QueryAsync("tenant",keys,id,ctx).ok());
    assert(c.Wait(id,0,result).code==StatusCode::PARTIAL_FAILED);
    assert(result.entryStatus[1].code==StatusCode::IO_ERROR && result.entryStatus[2].ok());
    stub.partial=false;
    std::byte data[16]{};
    MemoryRegion r{MemoryType::HOST,reinterpret_cast<std::uintptr_t>(data),16};
    std::vector<RegisteredMemory> registered;
    assert(c.RegisterRegions({r},registered).ok());
    KVBuffer entry{};
    entry.buffer={r,77};
    ctx.prerequisite=[]()->Status{throw std::runtime_error("inject");};
    assert(c.StoreAsync("tenant",{entry},id,ctx).ok());
    assert(c.Wait(id,0,result).code==StatusCode::INTERNAL_ERROR && stub.dispatches==2);
    std::promise<Status> gate;
    auto f=gate.get_future().share();
    ctx.prerequisite=[f]{return f.get();};
    assert(c.StoreAsync("tenant",{entry},id,ctx).ok());
    std::vector<TaskResult> out;
    assert(c.GetFinished({id,0},out).ok() && out[0].status.code==StatusCode::IN_PROGRESS &&
           out[1].status.code==StatusCode::TASK_NOT_FOUND);
    assert(c.Wait(id,1,result).code==StatusCode::TIMEOUT);
    assert(c.UnregisterRegions(registered).code==StatusCode::RESOURCE_BUSY);
    gate.set_value(Status::OK());
    ctx.prerequisite={};
    assert(c.DeleteAsync("tenant",keys,id,ctx).ok() && c.Wait(id,0,result).ok());
    assert(c.UnregisterRegions(registered).ok());
    assert(!c.StoreAsync("tenant",{entry},id,ctx).ok());
    // Deferred ErrorTask children leave the FIFO but stay queryable until settled.
    auto deferred=stub.deferred.get_future();
    stub.defer=true;
    TaskId first{};
    assert(c.DeleteAsync("tenant",{keys.front()},first,ctx).ok());
    auto task=deferred.get();
    assert(c.DeleteAsync("tenant",keys,id,ctx).ok() && c.Wait(id,0,result).ok());
    assert(!c.Check(first) && task->remaining==1);
    task->result.entryStatus.front()={StatusCode::TIMEOUT,{}};
    task->subTasks[0]->registrationClosed=true;
    stub.events->CompleteSubTask({task,0});
    assert(c.Wait(first,0,result).code==StatusCode::TIMEOUT);
    assert(c.Shutdown().ok());
}
