// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include "buffer/host_wire.h"
#include "kvclient/aiv_roce_provider.h"
#include "kvclient/buffer_manager.h"
#include "kvclient/cpu_roce_provider.h"
#include "runtime_test.h"
#include "stubs/aiv_appliance.h"
#include "stubs/aiv_runtime.h"

namespace {
using namespace kvclient;
using test::Until;
using Peer = cpu_roce::CpuRoceAppliance;

void CheckRing(TransportProvider& provider, Peer& peer, bool aiv)
{
    BufferManager buffers;
    IoLimits io;
    io.workersPerCore = 1;
    io.sgesPerGroup = 160;
    io.maxInflightWqe = 2 * io.sgesPerGroup;
    REQUIRE(buffers.Init(io, provider).ok());
    const auto layout = buffers.Layout();
    auto* ring = layout.rings[0].host;
    auto head = [&] { return hostwire::Position(ring->head); };
    const auto initial = head();
    ConnectionOptions options;
    options.dataQps = 2;
    ConnectionSpec spec{};
    spec.id = 7;
    spec.target = Target::M800;
    spec.source.endpoint.ip = spec.destination.ip = "127.0.0.1";
    spec.source.endpoint.hcaPort = 1;
    spec.source.role = SourceRole::Primary;
    spec.destination.port = peer.Port();
    options.sources.push_back(spec.source);
    REQUIRE(provider.Init(io, options, layout).ok());
    NegotiatedPath negotiated;
    REQUIRE(provider.CreateConnection(spec, negotiated).ok() && negotiated.qpCount == 2);

    auto submit = [&](unsigned count, bool interleave, bool rejectLast, bool failCopy = false) {
        GroupId group{};
        REQUIRE(buffers.AllocateSGEGroup(0, group).ok());
        std::vector<SlotKey> slots(count);
        REQUIRE(buffers.AllocateSGEBuffer(group, {slots.data(), count}).allocated == count);
        ResolvedIo entry{};
        const auto* ptr = &entry;
        SubBatch batch{};
        batch.request = {spec.node, Command::Exist, {}};
        batch.io = {&ptr, 1};
        batch.realIoNum = 1;
        for (unsigned i = 0; i < count; ++i) {
            entry.key.back() = rejectLast && i + 1 == count ? std::byte{} : std::byte{1};
            const auto qp = static_cast<QpId>(interleave && i < 4 ? i % 2 : 0);
            REQUIRE(buffers.Encode(group, slots[i], batch, {spec.id, qp}).ok());
        }
        // An earlier periodic marker must not replace the real per-QP tail.
        buffers.MarkSignaled(group, 0);
        SealedGroup sealed;
        REQUIRE(buffers.SealSGEGroup(group, sealed).ok());
        const auto status = provider.AsyncSend(sealed, layout.mirrorAddr, layout.shareAddr);
        REQUIRE(status.code == (failCopy ? StatusCode::IO_ERROR : StatusCode::OK));
        return group;
    };
    auto settle = [&](unsigned count, StatusCode last = StatusCode::OK) {
        ResponseView view;
        std::int64_t cursor = -1;
        REQUIRE(buffers.NextWRGroup(0, 1, cursor, view));
        REQUIRE(view.SlotCount() == count);
        for (SlotId i = 0; i < count; ++i) {
            PathId path{};
            IoResult result{};
            std::size_t n{};
            Until([&] {
                auto status = view.ReadResponse(i, path, n, {&result, 1});
                if (status.code == StatusCode::RESOURCE_BUSY ||
                    status.code == StatusCode::IN_PROGRESS) {
                    return false;
                }
                REQUIRE(status.ok() && n == 1);
                return true;
            });
            if (last != StatusCode::OK && i + 1U == count) { REQUIRE(result.code == last); }
            view.MarkProcessed(i);
        }
        REQUIRE(buffers.ReleaseInflightWQE(count).ok() && buffers.ReleaseWRGroup(view.Id()).ok());
    };
    auto advance = [&](GroupId id) {
        Until([&] {
            if (head() == id) { return true; }
            // Drive the normal watcher after an idle device kernel has exited.
            if (aiv) {
                QpEvent event{};
                REQUIRE(provider.WaitQPEvent(event).code == StatusCode::TIMEOUT);
            }
            return false;
        });
    };

    // QP 0 completes first. Release every WR slot before delivering QP 1's CQE.
    peer.holdCompletionQp = 1;
    const auto first = submit(5, true, true);
    Until([&] { return peer.sentCompletions == 1 && peer.replies == 4; });
    settle(5, StatusCode::INVALID_ARGUMENT);
    const auto image = hostwire::GroupAt<SGEGroup>(
        static_cast<std::byte*>(layout.mirrorAddr.deviceAddr), first, layout.sgesPerGroup);
    for (unsigned i = 0; i < 2; ++i) {
        REQUIRE(peer.lastSource[i] == reinterpret_cast<std::uintptr_t>(image.slots[2 + i].payload));
    }
    REQUIRE(head() == initial);
    if (aiv) {
        // Do not unmap a QP state still linked by an idle kernel.
        REQUIRE(provider.DeleteConnection(spec.id).code == StatusCode::RESOURCE_BUSY);
    }
    // A subsequent completed group must not release the earlier one out of order.
    const auto second = submit(1, false, false);
    if (!aiv) {
        Until([&] { return peer.sentCompletions == 2; });
    }
    REQUIRE(head() == initial);
    peer.holdCompletionQp = UINT32_MAX;
    advance(second);
    settle(1);
    REQUIRE(peer.sentCompletions == 3 && peer.commands == 5);

    // An all-local group needs no CQE. Cross both the ring and SQ boundaries.
    advance(submit(1, false, true));
    settle(1, StatusCode::INVALID_ARGUMENT);
    REQUIRE(peer.sentCompletions == 3);
    // QP 1's final doorbell precedes the full window on QP 0. Keep its
    // fence across a failed insertion, the intermediate CQE and a kernel yield.
    peer.holdCompletionQp = 1;
    const auto last = head();
    const auto large = submit(131, true, false);
    Until([&] {
        if (aiv) {
            QpEvent event{};
            REQUIRE(provider.WaitQPEvent(event).code == StatusCode::TIMEOUT);
        }
        return peer.sentCompletions == 5;
    });
    REQUIRE(head() == last);
    peer.holdCompletionQp = UINT32_MAX;
    advance(large);
    settle(131);
    REQUIRE(peer.sentCompletions == 6);
    for (unsigned round = 0; round < 3; ++round) {
        const auto group = submit(129, false, false);
        advance(group);
        settle(129);
        REQUIRE(peer.sentCompletions == 6 + (round + 1) * 2);
    }
    REQUIRE(peer.commands == 5 + 131 + 3 * 129);
    if (aiv) {
        // A failed copy behind a live group must reject only the new work.
        // The watcher must still be able to relaunch and finish the old fence.
        const auto before = head();
        peer.holdCompletionQp = 0;
        submit(1, false, false);
        settle(1);
        aiv_roce::test::FailCopyAsyncOn(2);
        const auto rejected = submit(1, false, false, true);
        settle(1, StatusCode::IO_ERROR);
        REQUIRE(head() == before);
        peer.holdCompletionQp = UINT32_MAX;
        advance(rejected);
    } else {
        // bad_wr rejected the only signaled tail. Its accepted prefix cannot
        // release the original slot on an empty CQ or a successful reply.
        const auto before = head();
        peer.holdDrain = true;
        peer.next = Peer::Fault::RejectTail;
        const auto id = submit(2, false, false);
        QpEvent event{};
        Until([&] { return provider.WaitQPEvent(event).ok(); });
        REQUIRE(event.path.connId == spec.id && event.path.qpId == 0);
        REQUIRE(provider.RequestQPError(event.path).ok());
        Until([&] { return peer.failedQueues == 1; });
        settle(2, StatusCode::CONNECTION_ERROR);
        REQUIRE(head() == before && !peer.drainSignals);
        peer.holdDrain = false;
        advance(id);
        REQUIRE(peer.drainSignals == 1);
    }
    REQUIRE(provider.DeleteConnection(spec.id).ok());
    REQUIRE(provider.Shutdown().ok() && !peer.liveQueues && !peer.liveRegions);
    REQUIRE(buffers.Shutdown().ok());
}
}  // namespace

int main()
{
    {
        Peer peer;
        CpuRoceProvider cpu;
        CheckRing(cpu, peer, false);
    }
    {
        aiv_roce::AivAppliance fixture;
        AivRoceProvider aiv;
        CheckRing(aiv, fixture.peer, true);
    }
}
