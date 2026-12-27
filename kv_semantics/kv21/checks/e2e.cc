#include "instance.h"
#include "kv21/cpu.h"
#include "kv21/lab.h"
#include "kv21/npu.h"
#include "kv21/names.h"
#include <algorithm>
#include <atomic>
#include <iostream>
#include <future>
#include <stdexcept>
#include <thread>

using namespace kv;
using namespace kv::v21;
using namespace std::chrono_literals;
namespace {
#define REQUIRE(expr) do { if (!(expr)) throw std::runtime_error( \
    std::string("line ") + std::to_string(__LINE__) + ": " #expr); } while (false)
void Ok(const Status& s)
{
    if (!s.ok()) throw std::runtime_error("unexpected status "+std::to_string(int(s.code))+" "+s.message);
}
CacheKey Key(std::size_t id)
{
    BinaryKey key{};
    key[0]=std::byte{0xaa};
    key[14]=std::byte((id>>8)&0xff);
    key[15]=std::byte(id&0xff);
    return CacheKey::FromBytes(key);
}
KvClientConfig Config(std::size_t nodes)
{
    KvClientConfig cfg;
    cfg.defaultWaitTimeoutMs=5000;
    for (std::size_t i=0; i<nodes; ++i) {
        TransportConfig t;
        t.nodeId=10+i;
        NodeEndpoint ep{};
        ep.ip="10.1.0."+std::to_string(t.nodeId);
        ep.port=4400;
        t.endpoints.push_back(ep);
        cfg.transportConfigs.push_back(t);
    }
    return cfg;
}
struct Fixture {
    std::shared_ptr<LabControls> stats=std::make_shared<LabControls>();
    std::vector<std::byte> data;
    std::vector<RegisteredMemory> mr;
    std::unique_ptr<Instance> instance;
    KvClient* client{};
    CpuProvider* cpu{};  // Borrowed only for the CPU recovery fixture.
    explicit Fixture(ReferenceOptions options={},std::size_t nodes=2,
                     std::unique_ptr<LocalViewExchange> exchange={}) : data(256*4096)
    {
        std::unique_ptr<Provider> provider;
        if (options.limits.backend==Backend::NpuRoce) provider=std::make_unique<NpuProvider>(stats);
        else {
            auto model=std::make_unique<CpuProvider>(stats);
            cpu=model.get();
            provider=std::move(model);
        }
        instance=std::make_unique<Instance>(std::move(provider),std::move(exchange),options);
        client=&instance->Client();
        Ok(client->Init(Config(nodes)));
        Ok(client->RegisterRegions({{MemoryType::HOST,reinterpret_cast<std::uintptr_t>(data.data()),data.size()}},mr));
        REQUIRE(mr.size()==1);
    }
    KVBuffer Item(std::size_t id,std::size_t pos)
    {
        KVBuffer b{};
        b.key=Key(id);
        b.buffer={mr[0].region,mr[0].handle};
        b.buffer.region.addr+=pos*4096;
        b.buffer.region.size=4096;
        return b;
    }
    TaskResult Wait(TaskId id)
    {
        TaskResult result;
        Ok(client->Wait(id,0,result));
        REQUIRE(std::all_of(result.entryStatus.begin(),result.entryStatus.end(),
                            [](const Status& s){return s.ok();}));
        return result;
    }
    void Close()
    {
        Ok(client->UnregisterRegions(mr));
        REQUIRE(!stats->mappings);
        Ok(client->Shutdown());
        REQUIRE(!stats->allocated && !stats->writers && !stats->connections && !stats->mappings);
        REQUIRE(stats->commands==stats->responses && !stats->pathErrors && !stats->linksAtShutdown);
        std::cout << "groups=" << stats->groups << " commands=" << stats->commands
                  << " io=" << stats->ios << " responses=" << stats->responses
                  << " peakBatch=" << stats->maxBatch << " DB=" << stats->doorbells
                  << " failures=" << stats->failed << " disconnects=" << stats->disconnects << std::endl;
    }
};
struct SenderGate {
    std::shared_ptr<LabControls> stats;
    explicit SenderGate(Fixture& f) : stats(f.stats) { stats->pauseSender=true; }
    ~SenderGate() { stats->pauseSender=false; }
};
template<class Predicate>
void Await(Predicate done)
{
    const auto until=std::chrono::steady_clock::now()+4s;
    while (!done()) {
        REQUIRE(std::chrono::steady_clock::now()<until);
        std::this_thread::sleep_for(1ms);
    }
}
void Merge()
{
    ReferenceOptions opts;
    opts.limits.batchIo=32;
    opts.links.dataQps=1;
    opts.links.maxInflightIo=32;
    opts.limits.ioSendTimeout=10000ms;
    Fixture f(opts,1);
    SenderGate hold(f);
    auto submit=[&](std::size_t start,std::size_t count) {
        std::vector<KVBuffer> vec;
        for (auto i=start;i<start+count;++i) vec.push_back(f.Item(i,i));
        TaskId id;
        IoContext c{};
        Ok(f.client->StoreAsync("default",vec,id,c));
        return id;
    };
    auto seed=submit(0,32);
    Await([&]{return f.stats->senderPaused==1;});
    auto a=submit(32,12), b=submit(44,40);
    TaskId marker;
    IoContext c{};
    c.prerequisite=[] { return Status::Error(StatusCode::CANCELED,"dispatch barrier"); };
    Ok(f.client->StoreAsync("default",{f.Item(90,90)},marker,c));
    TaskResult r;
    REQUIRE(f.client->Wait(marker,0,r).code==StatusCode::CANCELED);
    f.stats->failPostAt=2;
    f.stats->pauseSender=false;
    f.Wait(seed);
    REQUIRE(f.client->Wait(a,0,r).code==StatusCode::IO_ERROR);
    REQUIRE(r.entryStatus.size()==12);
    for (auto& entry:r.entryStatus) REQUIRE(entry.code==StatusCode::IO_ERROR);
    REQUIRE(f.client->Wait(b,0,r).code==StatusCode::PARTIAL_FAILED);
    REQUIRE(r.entryStatus.size()==40);
    for (int i=0;i<40;++i) REQUIRE(r.entryStatus[i].code==(i<20?StatusCode::IO_ERROR:StatusCode::OK));
    REQUIRE(f.stats->commands==3 && f.stats->ios==84 && f.stats->maxBatch==32);
    f.Close();
}
void Boundary()
{
    ReferenceOptions opts;
    opts.limits.batchIo=1;
    opts.links.dataQps=1;
    opts.links.maxInflightIo=2048;
    opts.limits.ioSendTimeout=10000ms;
    Fixture f(opts,1);
    std::vector<CacheKey> keys;
    for (int i=0;i<1025;++i) keys.push_back(Key(i));
    IoContext ctx{};
    TaskId id;
    Ok(f.client->QueryAsync("default",keys,id,ctx));
    auto result=f.Wait(id);
    REQUIRE(result.queryResult && result.queryResult->exists==std::vector<std::uint8_t>(1025,0));
    REQUIRE(f.stats->commands==1025 && f.stats->groups==2 && f.stats->signaled==8);
    f.stats->failAsyncAt=3;
    Ok(f.client->QueryAsync("default",{Key(0)},id,ctx));
    REQUIRE(f.client->Wait(id,0,result).code==StatusCode::IO_ERROR);
    Ok(f.client->QueryAsync("default",{Key(1)},id,ctx));
    f.Wait(id);
    REQUIRE(f.stats->groups==4 && f.stats->commands==1027 && f.stats->failed==1);
    f.Close();
}
void KeepAlive()
{
    ReferenceOptions opts;
    opts.links.keepAliveInterval=15ms;
    opts.links.keepAliveTimeout=500ms;
    Fixture f(opts,1);
    Await([&]{return f.stats->probes>=3;});
    f.Close();
    REQUIRE(f.stats->commands==f.stats->probes && !f.stats->failed);
}
void RoundTrip(Fixture& f,std::size_t count,GlobalEpoch expectedEpoch=0)
{
    std::vector<KVBuffer> entries;
    for (std::size_t i=0; i<count; ++i) {
        entries.push_back(f.Item(i,i));
        std::fill_n(f.data.begin()+i*4096,4096,std::byte(i+1));
    }
    auto expected=f.data;
    TaskId id;
    IoContext ctx{};
    Ok(f.client->StoreAsync("default",entries,id,ctx));
    REQUIRE(ctx.epoch==expectedEpoch && f.Wait(id).entryStatus.size()==count);
    std::fill(f.data.begin(),f.data.end(),std::byte{});
    Ok(f.client->LoadAsync("default",entries,id,ctx));
    REQUIRE(f.Wait(id).entryStatus.size()==count);
    REQUIRE(f.data==expected);
}
void Basic(bool minimal)
{
    Fixture f({},minimal?1:2);
    f.stats->reverseReplies=true;
    f.stats->duplicate=true;
    RoundTrip(f,minimal?1:17);
    if (!minimal) {
        TaskId id;
        IoContext ctx{};
        std::vector<CacheKey> keys{Key(0),Key(1),Key(75),Key(1)};
        Ok(f.client->QueryAsync("default",keys,id,ctx));
        auto result=f.Wait(id);
        REQUIRE(result.queryResult && result.queryResult->exists==std::vector<std::uint8_t>({1,1,0,1}));
        REQUIRE(result.queryResult->matchedKeyCount==2);
        Ok(f.client->DeleteAsync("default",{Key(1)},id,ctx));
        f.Wait(id);
        Ok(f.client->QueryAsync("default",keys,id,ctx));
        REQUIRE(f.Wait(id).queryResult->exists==std::vector<std::uint8_t>({1,0,0,0}));
        REQUIRE(f.stats->duplicateRejected==f.stats->commands);
    }
    f.Close();
}
void Concurrent()
{
    Fixture f;
    std::atomic<unsigned> errors{};
    std::vector<std::thread> pool;
    for (int t=0;t<8;++t) pool.emplace_back([&,t]{
        try {
            auto b=f.Item(t,t);
            IoContext context{};
            for (int n=0;n<12;++n) {
                auto start=f.data.begin()+t*4096;
                std::fill_n(start,4096,std::byte(n+1+t));
                TaskId id;
                Ok(f.client->StoreAsync("default",{b},id,context));
                f.Wait(id);
                std::fill_n(start,4096,std::byte{});
                Ok(f.client->LoadAsync("default",{b},id,context));
                f.Wait(id);
                REQUIRE(std::all_of(start,start+4096,[=](std::byte b){return b==std::byte(n+1+t);}));
            }
        } catch (const std::exception& e) { std::cerr<<e.what()<<"\n"; ++errors; }
    });
    for (auto& t:pool)t.join();
    REQUIRE(!errors && f.stats->ios==192);
    f.Close();
}
void Flow()
{
    ReferenceOptions opts;
    opts.links.dataQps=1;
    opts.links.maxInflightIo=4;
    Fixture f(opts,1);
    f.stats->delayMs=1;
    RoundTrip(f,17);
    REQUIRE(f.stats->maxBatch==4 && f.stats->commands==10 && f.stats->groups==10);
    f.Close();
    opts.limits.maxInflightWqe=2048;
    Fixture twoWorkers(opts,2);
    RoundTrip(twoWorkers,17);
    twoWorkers.Close();
    opts.limits.maxInflightWqe=1024;  // One ring would have a single physical group.
    Instance small(std::make_unique<CpuProvider>(std::make_shared<LabControls>()),nullptr,opts);
    REQUIRE(small.Client().Init(Config(1)).code==StatusCode::INVALID_ARGUMENT);
}
void Faults()
{
    Fixture f({},1);
    TaskId id;
    IoContext ctx{};
    TaskResult result;
    ctx.prerequisite=[]()->Status{throw std::runtime_error("fixture");};
    Ok(f.client->StoreAsync("default",{f.Item(1,0)},id,ctx));
    REQUIRE(f.client->Wait(id,0,result).code==StatusCode::INTERNAL_ERROR && f.stats->commands==0);
    ctx.prerequisite={};
    f.stats->failPostAt=2;
    f.stats->reverseReplies=true;
    std::vector<KVBuffer> entries;
    for(int i=0;i<17;++i) entries.push_back(f.Item(i,i));
    Ok(f.client->StoreAsync("default",entries,id,ctx));
    REQUIRE(f.client->Wait(id,0,result).code==StatusCode::PARTIAL_FAILED);
    REQUIRE(result.entryStatus.size()==17 && result.entryStatus[0].ok() &&
            result.entryStatus[16].code==StatusCode::IO_ERROR);
    f.stats->busyAt=3;
    Ok(f.client->DeleteAsync("default",{Key(2)},id,ctx));
    REQUIRE(f.client->Wait(id,0,result).code==StatusCode::CQE_RESOURCE_BUSY);
    REQUIRE(f.stats->commands==3);
    RoundTrip(f,1);
    f.Close();
}
void Epoch()
{
    ReferenceOptions options;
    options.links.snapshotCapacity=2;
    Fixture f(options);
    SnapshotRef original;
    Ok(f.instance->GetSnapshotForTest(kInvalidEpoch,original));
    auto bad=original->view;
    bad.nodeViews.erase(10);
    bad.kvnsViews[NamespaceId("default")]={11};
    auto& endpoints=bad.nodeViews.at(11).endpoints;
    endpoints.push_back(endpoints.front());
    REQUIRE(!f.instance->PublishForTest(bad,40).ok());
    RoundTrip(f,32);
    auto view=original->view;
    view.nodeViews.erase(11);
    view.kvnsViews[NamespaceId("default")]={10};
    Ok(f.instance->PublishForTest(view,41));
    REQUIRE(!f.instance->PublishForTest(view,41).ok());
    TaskId id;
    IoContext ctx{};
    Ok(f.client->QueryAsync("default",{Key(5)},id,ctx));
    REQUIRE(ctx.epoch==41);
    f.Wait(id);
    Ok(f.instance->PublishForTest(view,42));
    SnapshotRef current;
    REQUIRE(!f.instance->GetSnapshotForTest(0,current).ok() && original->globalEpoch==0);
    Ok(f.client->QueryAsync("default",{Key(5)},id,ctx));
    f.Wait(id);
    REQUIRE(ctx.epoch==41);
    IoContext newer{};
    Ok(f.client->QueryAsync("default",{Key(5)},id,newer));
    REQUIRE(newer.epoch==42);
    f.Wait(id);
    auto count=f.stats->commands.load();
    ctx.epoch=0;
    REQUIRE(!f.client->QueryAsync("default",{Key(5)},id,ctx).ok() && !id && f.stats->commands==count);
    ctx.epoch=(1ULL<<32)+41;
    REQUIRE(!f.client->QueryAsync("default",{Key(5)},id,ctx).ok() && !id && f.stats->commands==count);
    f.Close();
}
struct LocalCopy final : LocalViewExchange {
    SharedView source{};
    Status Read(SharedView& out) override { out=source; return Status::OK(); }
    Status Publish(const SharedView&) override { std::abort(); }
};
void SourceRoutes()
{
    for (auto target : {Target::M800,Target::M900}) {
        auto exchange=std::make_unique<LocalCopy>();
        exchange->source.globalEpoch=77;
        NodeView node{};
        node.nodeId=node.localId=10;
        node.nodeType=target;
        node.endpoints=Config(1).transportConfigs.front().endpoints;
        exchange->source.view.nodeViews.emplace(10,node);
        exchange->source.view.kvnsViews[NamespaceId("default")]={10};
        ReferenceOptions opts;
        opts.links.adminQp=false;
        opts.links.dataQps=1;
        opts.view.emplace();
        opts.view->role=ViewRole::LocalSlaver;
        opts.view->mode=ViewMode::Dynamic;
        opts.view->refreshInterval=1min;
        opts.view->refreshTimeout=5min;
        opts.view->virtualNodes=20;
        Fixture f(opts,0,std::move(exchange));
        RoundTrip(f,17,77);
        TaskId id;
        IoContext ctx{};
        Ok(f.client->QueryAsync("default",{Key(3),Key(99)},id,ctx));
        auto result=f.Wait(id);
        REQUIRE(ctx.epoch==77 && result.queryResult &&
                result.queryResult->exists==std::vector<std::uint8_t>({1,0}));
        Ok(f.client->DeleteAsync("default",{Key(3)},id,ctx));
        f.Wait(id);
        f.Close();
    }
}
void ErrorWindow()
{
    ReferenceOptions opts;
    opts.limits.ioSendTimeout=40ms;
    opts.links.reconnectDelays={1s};
    Fixture f(opts,1);
    f.stats->failConnect=10;
    SnapshotRef old;
    Ok(f.instance->GetSnapshotForTest(kInvalidEpoch,old));
    auto next=old->view;
    next.nodeViews.at(10).endpoints.front().port++;
    const auto submitted=std::chrono::steady_clock::now();
    Ok(f.instance->PublishForTest(next,52));
    Await([&] {
        SnapshotRef current;
        return f.instance->GetSnapshotForTest(52,current).ok();
    });
    REQUIRE(std::chrono::steady_clock::now()-submitted>=950ms);
    TaskId id;
    IoContext ctx{};
    const auto begin=std::chrono::steady_clock::now();
    Ok(f.client->QueryAsync("default",{Key(1),Key(2)},id,ctx));
    TaskResult result;
    REQUIRE(f.client->Wait(id,1500,result).code==StatusCode::TIMEOUT);
    REQUIRE(ctx.epoch==52 && std::chrono::steady_clock::now()-begin>=40ms);
    REQUIRE(result.entryStatus.size()==2 && result.entryStatus[0].code==StatusCode::TIMEOUT &&
            result.entryStatus[1].code==StatusCode::TIMEOUT);
    REQUIRE(!f.stats->groups && !f.stats->commands && !f.stats->qpErrorRequests);
    f.stats->failConnect=0;
    Await([&]{return f.stats->connections==1;});
    RoundTrip(f,1,52);
    f.Close();
}
void OneWqe()
{
    for (auto backend : {Backend::CpuRoce, Backend::NpuRoce}) {
        ReferenceOptions opts;
        opts.limits.backend=backend;
        opts.limits.workersPerCore=1;
        opts.limits.maxInflightWqe=1;
        opts.limits.ioSendTimeout=5ms;
        opts.limits.batchIo=1;
        Fixture f(opts,1);
        SenderGate gate(f);
        TaskId id;
        IoContext ctx{};
        Ok(f.client->StoreAsync("default",{f.Item(0,0),f.Item(1,1)},id,ctx));
        Await([&]{return f.stats->senderPaused>0;});
        std::this_thread::sleep_for(25ms);
        REQUIRE(!f.client->Check(id) && !f.stats->responses && !f.stats->qpErrorRequests);
        f.stats->pauseSender=false;
        REQUIRE(f.Wait(id).entryStatus.size()==2);
        RoundTrip(f,17);
        REQUIRE(f.stats->groups==36 && f.stats->commands==36 && f.stats->ios==36);
        REQUIRE(!f.stats->failed && !f.stats->qpErrorRequests);
        f.Close();
    }
}
void NodePressure()
{
    for (int cap : {1, -1}) {
        ReferenceOptions opts;
        opts.limits.maxInflightNode=cap;
        opts.limits.ioSendTimeout=5ms;
        opts.links.dataQps=1;
        opts.links.maxInflightIo=4;
        opts.scanners=2;
        Fixture f(opts,4);
        SenderGate gate(f);
        TaskId id;
        IoContext ctx{};
        std::vector<KVBuffer> items;
        for (int i=0;i<64;++i) items.push_back(f.Item(i,i));
        Ok(f.client->StoreAsync("default",items,id,ctx));
        Await([&]{return f.stats->senderPaused>0;});
        std::this_thread::sleep_for(40ms);
        REQUIRE(!f.client->Check(id) && !f.stats->qpErrorRequests);
        f.stats->pauseSender=false;
        REQUIRE(f.Wait(id).entryStatus.size()==64);
        RoundTrip(f,64);
        REQUIRE(f.stats->ios==192 && !f.stats->failed && !f.stats->qpErrorRequests);
        f.Close();
    }
}
void Timeout()
{
    for (auto backend : {Backend::CpuRoce, Backend::NpuRoce}) {
        ReferenceOptions opts;
        opts.limits.backend=backend;
        opts.limits.ioSendTimeout=15ms;
        opts.links.dataQps=2;
        Fixture f(opts,1);
        f.stats->holdResponseAt=1;
        TaskId id;
        IoContext ctx{};
        TaskResult result;
        const auto begin=std::chrono::steady_clock::now();
        Ok(f.client->StoreAsync("default",{f.Item(1,0)},id,ctx));
        Await([&]{return f.stats->heldResponses==1;});
        REQUIRE(f.client->UnregisterRegions(f.mr).code==StatusCode::RESOURCE_BUSY);
        std::this_thread::sleep_for(50ms);
        REQUIRE(!f.stats->qpErrorRequests && !f.stats->responses && !f.client->Check(id));
        if (backend==Backend::CpuRoce) {
            REQUIRE(f.client->Wait(id,1,result).code==StatusCode::TIMEOUT);
            REQUIRE(f.client->Wait(id,1,result).code==StatusCode::TASK_NOT_FOUND);
            REQUIRE(f.client->UnregisterRegions(f.mr).code==StatusCode::RESOURCE_BUSY);
        } else {
            REQUIRE(f.client->Wait(id,0,result).code==StatusCode::CONNECTION_ERROR);
            REQUIRE(result.entryStatus.size()==1 &&
                    result.entryStatus[0].code==StatusCode::CONNECTION_ERROR);
        }
        Await([&]{return f.stats->responses==1 && !f.stats->heldResponses && !f.stats->writers;});
        REQUIRE(std::chrono::steady_clock::now()-begin>=1s);
        REQUIRE(f.stats->qpErrorRequests==1 && f.stats->flushed==1 &&
                f.stats->failed==1 && f.stats->errorCQEs>=1);
        // The other active data QP can still serve IO. The timed-out slot must not alias it.
        RoundTrip(f,1);
        REQUIRE(f.stats->commands==3 && f.stats->failed==1);
        f.Close();
    }
}
void RetireWithMissingReply()
{
    Fixture f({},1);
    f.stats->holdResponseAt=1;
    TaskId id;
    IoContext ctx{};
    Ok(f.client->StoreAsync("default",{f.Item(2,0)},id,ctx));
    Await([&]{return f.stats->heldResponses==1;});
    SnapshotRef old;
    Ok(f.instance->GetSnapshotForTest(kInvalidEpoch,old));
    auto view=old->view;
    view.nodeViews.at(10).endpoints.front().port++;
    Ok(f.instance->PublishForTest(view,51));
    Await([&]{
        SnapshotRef current;
        return f.instance->GetSnapshotForTest(51,current).ok();
    });
    REQUIRE(!f.stats->disconnects && f.stats->heldResponses==1);
    TaskResult result;
    const auto status=f.client->Wait(id,3000,result);
    std::cout << "retire status=" << static_cast<int>(status.code)
              << " held=" << f.stats->heldResponses << " requests=" << f.stats->qpErrorRequests
              << " flushed=" << f.stats->flushed << std::endl;
    REQUIRE(status.code==StatusCode::CONNECTION_ERROR);
    Await([&]{return f.stats->disconnects>=1;});
    REQUIRE(f.stats->qpErrorRequests==1 && !f.stats->heldResponses && f.stats->flushed==1);
    RoundTrip(f,1,51);
    f.Close();
}
void Recovery()
{
    ReferenceOptions opts;
    opts.links.dataQps=1;
    opts.limits.ioSendTimeout=10000ms;  // Allow the CM to finish installing the new handshake.
    Fixture f(opts,1);
    RoundTrip(f,1);
    auto original=f.stats->lastCreated.load();
    REQUIRE(original);
    // Both data and admin must fail before there are no Active QPs.
    REQUIRE(f.cpu);
    Ok(LabControls::InjectEvent(*f.cpu,{{original,0},1}));
    Ok(LabControls::InjectEvent(*f.cpu,{{original,1},1}));
    Await([&]{return f.stats->disconnects==1 && f.stats->lastCreated!=original && f.stats->connections==1;});
    REQUIRE(f.stats->eventsConsumed==2 && f.stats->connections==1);
    REQUIRE(!LabControls::InjectEvent(*f.cpu,{{original,0},1}).ok());
    std::fill(f.data.begin(),f.data.end(),std::byte{});
    TaskId id;
    IoContext ctx{};
    Ok(f.client->LoadAsync("default",{f.Item(0,0)},id,ctx));
    f.Wait(id);
    REQUIRE(std::all_of(f.data.begin(),f.data.begin()+4096,[](auto b){return b==std::byte{1};}));
    f.Close();
}
void KeyAndNamespace()
{
    ReferenceOptions opts;
    opts.namespaces={"a","b"};
    Fixture f(opts,1);
    auto first=f.Item(1,0);
    BinaryKey bytes{};
    bytes[0]=std::byte{0xbb};
    bytes[15]=std::byte{1};
    auto other=CacheKey::FromBytes(bytes);
    IoContext ctx{};
    TaskId id;
    Ok(f.client->StoreAsync("a",{first},id,ctx));
    f.Wait(id);
    for (const auto* name:{"a","b"}) {
        Ok(f.client->QueryAsync(name,{other,first.key},id,ctx));
        auto result=f.Wait(id);
        std::vector<std::uint8_t> expected{0,static_cast<std::uint8_t>(name[0]=='a')};
        REQUIRE(result.queryResult && result.queryResult->exists==expected);
    }
    auto before=f.stats->commands.load();
    auto st=f.client->QueryAsync("unknown",{first.key},id,ctx);
    if (st.ok()) {
        TaskResult result;
        st=f.client->Wait(id,0,result);
    }
    REQUIRE(!st.ok() && f.stats->commands==before);
    f.Close();
}
void Observability()
{
    Fixture f({},1);
    TaskId id;
    IoContext ctx{};
    std::promise<void> entered, permit;
    auto ready=permit.get_future().share();
    ctx.prerequisite=[&]{entered.set_value(); ready.wait(); return Status::OK();};
    Ok(f.client->StoreAsync("default",{f.Item(7,7)},id,ctx));
    entered.get_future().wait();
    std::promise<void> launched;
    auto result=std::async(std::launch::async,[&]{
        TaskResult out;
        launched.set_value();
        return f.client->Wait(id,0,out);
    });
    launched.get_future().wait();
    auto before=result.wait_for(15ms);
    auto observed=f.client->Check(id);
    permit.set_value();
    Ok(result.get());
    REQUIRE(before==std::future_status::timeout && !observed && f.client->Check(id));
    f.Close();
}
void Drain()
{
    ReferenceOptions opts;
    opts.links.maxInflightIo=1;
    opts.links.dataQps=1;
    Fixture f(opts,1);
    f.stats->delayMs=2;
    TaskId id;
    IoContext ctx{};
    std::vector<KVBuffer> items;
    for(unsigned i=0;i<17;++i) items.push_back(f.Item(i,i));
    Ok(f.client->StoreAsync("default",items,id,ctx));
    Ok(f.client->Shutdown());
    REQUIRE(f.stats->ios==17 && f.stats->commands==17 && f.stats->responses==17);
    REQUIRE(!f.stats->failed && !f.stats->writers && !f.stats->connections &&
            !f.stats->allocated && !f.stats->mappings);
}
void Npu()
{
    ReferenceOptions opts;
    opts.limits.backend=Backend::NpuRoce;
    Fixture f(opts,1);
    RoundTrip(f,17);
    REQUIRE(f.stats->tailCopies==f.stats->groups && f.stats->headCopies==f.stats->groups);
    auto published=f.stats->tailCopies.load();
    f.stats->failH2DAt=f.stats->h2d+1;
    IoContext ctx{};
    TaskId id;
    TaskResult result;
    for(int i=0;i<2;++i) {
        Ok(f.client->QueryAsync("default",{Key(0)},id,ctx));
        REQUIRE(f.client->Wait(id,0,result).code==StatusCode::IO_ERROR);
    }
    REQUIRE(f.stats->tailCopies==published);
    f.Close();
}
}  // namespace
int main(int argc,char** argv)
{
    const std::string name=argc>1?argv[1]:"minimal";
    try {
        if(name=="minimal" || name=="crud") Basic(name=="minimal");
        else if(name=="concurrent") Concurrent();
        else if(name=="sources") SourceRoutes();
        else if(name=="errorwindow") ErrorWindow();
        else if(name=="onewqe") OneWqe();
        else if(name=="nodepressure") NodePressure();
        else if(name=="flow") Flow();
        else if(name=="faults") Faults();
        else if(name=="epoch") Epoch();
        else if(name=="retire") RetireWithMissingReply();
        else if(name=="timeout") Timeout();
        else if(name=="npu") Npu();
        else if(name=="merge") Merge();
        else if(name=="drain") Drain();
        else if(name=="check") Observability();
        else if(name=="recover") Recovery();
        else if(name=="key") KeyAndNamespace();
        else if(name=="boundary") Boundary();
        else if(name=="keepalive") KeepAlive();
        else return 2;
        std::cout << "PASS " << name << std::endl;
        return 0;
    } catch (const std::exception& e) {
        std::cerr << name << ": " << e.what() << std::endl;
        return 1;
    }
}
