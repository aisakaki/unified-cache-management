#pragma once
#include "kv21/codec.h"
#include "kv21/lab.h"
#include <cassert>
#include <thread>
#include <new>
#include <type_traits>

namespace kv::v21 {
template<class P>
void VerifyModel(Backend backend)
{
    static_assert(std::is_base_of_v<Provider, P> && !std::is_base_of_v<LabProvider, P>);
    bool npu = backend == Backend::NpuRoce;
    IoLimits limits{};
    limits.backend = backend;
    limits.sendCores = limits.workersPerCore = 1;
    limits.maxInflightWqe = 1024;
    ConnectionOptions opts{};
    opts.dataQps = 2;
    opts.maxInflightIo = 8;
    for (auto ip : {"A","B"}) {
        SourceEndpoint src{};
        src.endpoint.ip = ip;
        opts.sources.push_back(src);
    }
    P real;
    assert(real.Init(limits,opts).code == StatusCode::UNSUPPORTED);
    auto stats = std::make_shared<LabControls>();
    P p(stats);
    assert(p.Init(limits,opts).ok());
    ConnectionSpec spec{41,10,Target::M900,opts.sources[1],{}};
    NegotiatedPath path{};
    assert(p.CreateConnection(spec,path).ok() && path.nic==2 && path.qps.size()==3);
    QpEvent event{};
    assert(LabControls::InjectEvent(p, {{41, 0}, 1}).ok());
    assert(p.PollQPEvent(event).ok() && event.path.connId == 41 && event.path.qpId == 0 &&
           event.deviceEvent == 1 && stats->eventsConsumed == 1);
    assert(p.PollQPEvent(event).code == StatusCode::IN_PROGRESS);
    std::byte payload[64]{};
    MemoryRegion region{MemoryType::HOST,reinterpret_cast<std::uintptr_t>(payload),sizeof(payload)};
    std::vector<RegisteredMemory> regs;
    std::vector<RegistrationOutcome> per;
    stats->failNic = 2;
    assert(!p.RegisterRegions({&region,1},regs,per).ok() && regs.empty());
    assert(!stats->mappings && per.size()==2 && per[0].rollback->ok());
    stats->failNic = 0;
    assert(p.RegisterRegions({&region,1},regs,per).ok() && stats->mappings==2);
    SelectedPath selected{};
    selected.id = {41,0};
    selected.nic = path.nic;
    selected.protectionDomain = path.protectionDomain;
    Buffer b{region,regs.front().handle};
    MrUse use{};
    assert(p.ResolveMemory(selected,{&b,1},{&use,1}).ok());
    assert(use.mrKey != regs.front().tokenId);
    ++selected.protectionDomain;
    assert(!p.ResolveMemory(selected,{&b,1},{&use,1}).ok());
    assert(p.UnregisterRegions({regs.data(),1},per).ok());
    assert(!p.UnregisterRegions({regs.data(),1},per).ok());

    BufferLayout layout{};
    layout.groupCount = 2;
    layout.wrGroupCount = layout.groupCount*kResponseRatio;
    layout.responseOffset = 4096;
    assert(p.Malloc(2*sizeof(SGEGroup),MemType::Mirror,layout.mirrorAddr).ok());
    assert(p.Malloc(layout.responseOffset+layout.wrGroupCount*sizeof(WRGroup),MemType::Share,layout.shareAddr).ok());
    assert((layout.mirrorAddr.hostAddr!=layout.mirrorAddr.deviceAddr)==npu);
    assert(layout.shareAddr.hostAddr==layout.shareAddr.deviceAddr);
    auto* ring = ::new (layout.shareAddr.hostAddr) RingProgress{};
    codec::StorePosition(ring->head,1);
    codec::StorePosition(ring->tail,1);
    layout.rings.push_back({0,0,1,1,ring,nullptr});
    assert(p.Start(layout).ok());
    stats->duplicate = true;
    if (npu) stats->failH2DAt = 2;
    else stats->failPostAt = 2;
    for (GroupId g=0; g<3; ++g) {
        auto id = g%2;
        auto* image = ::new (static_cast<std::byte*>(layout.mirrorAddr.hostAddr)+id*sizeof(SGEGroup)) SGEGroup{};
        auto wr = static_cast<WRGroupId>(id);
        ::new (static_cast<std::byte*>(layout.shareAddr.hostAddr)+layout.responseOffset+wr*sizeof(WRGroup)) WRGroup{};
        for (SlotId i=0; i<2; ++i) {
            auto& slot = image->slots[i];
            auto& rsp = codec::Response(layout,{wr,i});
            codec::Put(slot.meta,i);
            codec::Put(slot.meta+3,ConnectionId{41});
            codec::Put(rsp.meta+3,ConnectionId{41});
            codec::Put(slot.meta+6,std::uint8_t{1});
            codec::Put(slot.payload,codec::Opcode(Command::KeepAlive));
            codec::Put(slot.payload+2,i);
            codec::Put(slot.payload+12,static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(rsp.payload)));
        }
        codec::StorePosition(ring->tail,id);
        assert(p.AsyncSend({0,id,wr,2,image},layout.mirrorAddr,layout.shareAddr).ok());
        for (int tick=0; tick<2000 && !p.CheckWritersStopped(wr).ok(); ++tick)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        assert(p.CheckWritersStopped(wr).ok() && codec::LoadPosition(ring->head)==id);
        assert(codec::Ready(codec::Response(layout,{wr,0})));
    }
    assert(stats->responses==6 && stats->duplicateRejected==6 && stats->writers==0);
    if (npu) {
        assert(stats->tailCopies==1 && stats->headCopies==1 && stats->failed==4);
    } else {
        assert(stats->doorbells==3 && stats->failed==1 && stats->probes==5);
    }
    assert(p.Quiesce().ok() && p.DeleteConnection(41).ok());
    assert(!LabControls::InjectEvent(p, {{41, 0}, 1}).ok());
    assert(p.Free(MemType::Mirror,layout.mirrorAddr).ok());
    assert(p.Free(MemType::Share,layout.shareAddr).ok());
    assert(p.Shutdown().ok() && !stats->allocated && !stats->mappings);
}

template<class P>
void VerifyDrain(Backend backend, std::size_t cores)
{
    using Code = StatusCode;
    auto await = [](auto ready) {
        for (int tick=0; tick<2000 && !ready(); ++tick)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        assert(ready());
    };
    const bool npu = backend == Backend::NpuRoce;
    auto stats = std::make_shared<LabControls>();
    P p(stats);
    IoLimits limits{};
    limits.backend = backend;
    limits.sendCores = cores;
    limits.workersPerCore = 2 / cores;
    limits.maxInflightWqe = 2048;
    ConnectionOptions opts{};
    opts.dataQps = 2;
    opts.maxInflightIo = 256;
    opts.adminQp = false;
    opts.sources.emplace_back();
    assert(p.Init(limits,opts).ok());
    ConnectionSpec spec{41,10,cores==1 ? Target::M800 : Target::M900,opts.sources.front(),{}};
    NegotiatedPath path{};
    assert(p.CreateConnection(spec,path).ok() && path.qps.size()==2);
    BufferLayout layout{};
    layout.groupCount = 4;
    layout.wrGroupCount = 4*kResponseRatio;
    layout.responseOffset = 4096;
    assert(p.Malloc(layout.groupCount*sizeof(SGEGroup),MemType::Mirror,layout.mirrorAddr).ok());
    assert(p.Malloc(layout.responseOffset+layout.wrGroupCount*sizeof(WRGroup),
                    MemType::Share,layout.shareAddr).ok());
    auto* share = static_cast<std::byte*>(layout.shareAddr.hostAddr);
    for (WorkerId worker=0; worker<2; ++worker) {
        auto* ring = ::new (share+worker*sizeof(RingProgress)) RingProgress{};
        ring->head.groupId = ring->tail.groupId = worker+2;
        layout.rings.push_back({worker,worker,worker+2,2,ring,nullptr});
    }
    assert(p.Start(layout).ok());
    assert(!p.RequestQPError({41,2}).ok());
    auto post = [&](WorkerId worker, WRGroupId wr, QpId qp, std::size_t n) {
        auto& r = *layout.rings[worker].host;
        assert(p.CheckWritersStopped(wr).ok());
        assert(codec::LoadPosition(r.head)==codec::LoadPosition(r.tail));
        const auto id = codec::LoadPosition(r.head) == worker ? worker+2 : worker;
        auto* mirror = static_cast<std::byte*>(layout.mirrorAddr.hostAddr);
        auto* image = ::new (mirror+id*sizeof(SGEGroup)) SGEGroup{};
        ::new (share+layout.responseOffset+wr*sizeof(WRGroup)) WRGroup{};
        for (SlotId i=0; i<n; ++i) {
            auto& slot = image->slots[i];
            auto& rsp = codec::Response(layout,{wr,i});
            codec::Put(slot.meta,i);
            codec::Put(slot.meta+2,static_cast<std::uint8_t>(i==127));
            codec::Put(slot.meta+3,spec.id);
            codec::Put(rsp.meta+3,spec.id);
            codec::Put(slot.meta+5,qp);
            codec::Put(slot.meta+6,std::uint8_t{1});
            codec::Put(slot.payload,codec::Opcode(Command::KeepAlive));
            codec::Put(slot.payload+2,i);
            codec::Put(slot.payload+12,static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(rsp.payload)));
        }
        codec::StorePosition(r.tail,id);
        assert(p.AsyncSend({worker,id,wr,n,image},layout.mirrorAddr,layout.shareAddr).ok());
    };
    auto verify = [&](WRGroupId wr, SlotId slot, Code code) {
        await([&]{return p.CheckWritersStopped(wr).ok();});
        auto& rsp = codec::Response(layout,{wr,slot});
        assert(codec::Ready(rsp));
        assert(codec::Get<std::uint8_t>(rsp.payload+1) == codec::CodeIndex(code));
    };

    // A signaled local completion reclaims 128 SQEs, but one command is still
    // waiting for its business response. The other ring may make progress.
    stats->holdResponseAt = 2;
    post(0,0,0,128);
    await([&]{return stats->responses==127 && stats->sqReclaimed==128;});
    assert(stats->signaled==1 && stats->localCQEs==1 && stats->doorbells==1);
    assert(stats->heldResponses==1 && !stats->sqOutstanding);
    assert(p.CheckWritersStopped(0).code == Code::IN_PROGRESS);
    assert(!codec::Ready(codec::Response(layout,{0,1})));
    stats->holdResponseAt = 129;
    post(1,1,1,1);
    await([&]{return stats->heldResponses==2;});
    assert(stats->writers==2 && stats->sqOutstanding==1);
    assert(p.DeleteConnection(spec.id).code==Code::RESOURCE_BUSY);
    assert(p.RequestQPError({41,0}).ok());
    assert(p.RequestQPError({41,0}).ok());
    verify(0,1,Code::CONNECTION_ERROR);
    assert(stats->flushed==1 && stats->qpErrorRequests==1 && stats->heldResponses==1);
    assert(!codec::Ready(codec::Response(layout,{1,0})));
    assert(stats->sqOutstanding==1 && stats->writers==1);
    assert(p.RequestQPError({41,1}).ok());
    verify(1,0,Code::CONNECTION_ERROR);
    assert(stats->errorCQEs==2 && stats->flushed==2 && !stats->sqOutstanding && !stats->writers);

    if (npu) {
        await([&]{return !stats->pendingEvents;});
        assert(stats->kernelLaunches && stats->kernelExits==stats->kernelLaunches && stats->tailRefreshes);
    }
    auto launches = stats->kernelLaunches.load();
    post(0,2,0,1); // Stale path after drain. A local flush is the only response.
    verify(2,0,Code::CONNECTION_ERROR);
    assert(stats->flushed==3 && stats->responses==130 && stats->doorbells==2);
    if (npu) assert(stats->kernelLaunches>launches);

    assert(p.DeleteConnection(spec.id).ok());
    ++spec.id;
    assert(p.CreateConnection(spec,path).ok());
    stats->failPostAt = 131;
    post(0,3,0,1);
    if (npu) {
        await([&]{return stats->heldResponses==1;});
        assert(stats->npuCQPolls==1 && !codec::Ready(codec::Response(layout,{3,0})));
        assert(p.RequestQPError({spec.id,0}).ok());
        verify(3,0,Code::CONNECTION_ERROR);
    } else {
        verify(3,0,Code::IO_ERROR);
        assert(!stats->npuCQPolls && stats->errorCQEs==3);
    }
    stats->failCQEAt = 132;
    if (npu) stats->failPostAt = 132;
    post(1,4,1,1);
    verify(4,0,Code::IO_ERROR);
    if (npu) assert(stats->npuCQPolls==2 && stats->postErrors==2);
    stats->failCQEAt = 133;
    post(1,5,1,1);
    verify(5,0,Code::IO_ERROR);
    post(1,6,1,1);
    verify(6,0,Code::OK);

    // A delayed send accepted before the timeout must also be drained.
    stats->pauseSender = true;
    post(1,7,1,1);
    await([&]{return stats->senderPaused==1;});
    assert(p.DeleteConnection(spec.id).code==Code::RESOURCE_BUSY);
    assert(p.RequestQPError({spec.id,1}).ok());
    verify(7,0,Code::CONNECTION_ERROR);
    assert(!stats->senderPaused && !stats->writers && !stats->heldResponses && !stats->sqOutstanding);
    assert(stats->commands==135 && stats->responses==135 && !stats->pathErrors);
    if (npu) {
        // With the first kernel still pending, a second submission must record a
        // successor event. On two cores a single event covers both cores.
        await([&]{return !stats->pendingEvents;});
        assert(p.DeleteConnection(spec.id).ok());
        ++spec.id;
        assert(p.CreateConnection(spec,path).ok());
        stats->pauseSender = false;
        stats->pauseKernel = true;
        launches = stats->kernelLaunches.load();
        post(0,8,0,1);
        await([&]{return stats->pendingEvents==1;});
        post(1,9,1,1);
        await([&]{return stats->pendingEvents==2;});
        assert(stats->kernelLaunches==launches+2 && stats->responses==135);
        stats->pauseKernel = false;
        verify(8,0,Code::OK);
        verify(9,0,Code::OK);
        assert(stats->commands==137 && stats->responses==137 && !stats->pathErrors);
    }
    assert(p.Quiesce().ok() && !stats->sqOutstanding && !stats->writers);
    if (npu) {
        assert(stats->kernelLaunches==stats->kernelExits && !stats->pendingEvents);
        assert(stats->headCopies==stats->tailCopies && stats->headCopies==stats->groups);
    } else assert(!stats->kernelLaunches && !stats->headCopies && !stats->tailCopies);
    assert(p.DeleteConnection(spec.id).ok());
    assert(p.Free(MemType::Mirror,layout.mirrorAddr).ok());
    assert(p.Free(MemType::Share,layout.shareAddr).ok());
    assert(p.Shutdown().ok() && !stats->allocated && !stats->mappings);
}
}  // namespace kv::v21
