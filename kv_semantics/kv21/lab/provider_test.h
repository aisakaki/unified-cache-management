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
    layout.wrGroupCount = 2;
    layout.responseOffset = 1024;
    assert(p.Malloc(2*sizeof(SGEGroup),MemType::Mirror,layout.mirrorAddr).ok());
    assert(p.Malloc(1024+2*sizeof(WRGroup),MemType::Share,layout.shareAddr).ok());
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
        ::new (static_cast<std::byte*>(layout.shareAddr.hostAddr)+1024+wr*sizeof(WRGroup)) WRGroup{};
        for (SlotId i=0; i<2; ++i) {
            auto& slot = image->slots[i];
            auto& rsp = codec::Response(layout,{wr,i});
            codec::Put(slot.meta,i);
            codec::Put(slot.meta+3,ConnectionId{41});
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
}  // namespace kv::v21
