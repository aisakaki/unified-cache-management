#pragma once
#include "kv21/lab.h"
#include "kv21/codec.h"
#include <condition_variable>
#include <deque>
#include <map>
#include <mutex>
#include <set>
#include <thread>
#include <tuple>

namespace kv::v21 {
struct LabProvider::State {
    struct Registration {
        MemoryRegion region;
        std::vector<std::uint32_t> keys;
    };
    // SQ accounting belongs to the device model, never to CM's business IO ledger.
    struct LocalQP {
        bool requested{}, error{};
        std::optional<std::size_t> owner;
        std::size_t outstanding{};
    };
    struct Link {
        NodeId node;
        NegotiatedPath path;
        std::vector<LocalQP> local;
        std::size_t sendRefs{};  // One per command, including queued and held slots.
    };
    struct Allocation { MemType kind; std::size_t bytes; void* device; };
    struct DeviceRing {
        RingProgress progress{};
        bool blocked{};                  // Copy stream only.
        std::size_t consecutiveEmpty{};  // Assigned core only.
    };

    State(Backend b, std::shared_ptr<LabControls> c) : backend(b), controls(std::move(c)) {}
    Backend backend;
    std::shared_ptr<LabControls> controls;
    IoLimits limits{};
    ConnectionOptions config{};
    BufferLayout layout{};
    std::vector<DeviceRing> device;
    std::mutex mutex;
    std::mutex diskMutex;  // Never serialize timeout submission behind simulated data copies.
    std::condition_variable work;
    bool initialized{}, running{}, stop{};
    // At most one unconsumed descriptor per ring position, including a failure.
    struct Send { SealedGroup group; bool rejected; };
    struct Queue {
        std::vector<Send> slots;
        std::size_t front{}, size{};
    };
    std::vector<Queue> queues;
    std::vector<std::thread> senders;
    // One ordered copy queue per sender. A kernel event spans all simulated AIV cores.
    std::vector<std::deque<Send>> staged;
    std::vector<std::thread> cores;
    std::size_t pending{}, generation{}, activeCores{};
    bool copiesDone{}, postingDone{};
    struct CQE {
        std::size_t reclaimed;
        StatusCode status;
        WRGroupId group;
        SlotId slot;
    };
    std::vector<std::deque<CQE>> completions;
    std::vector<std::thread> pollers;
    std::vector<std::size_t> writing;  // Unpublished responses, indexed by WR group.
    struct HeldResponse {
        PathId path;
        WRGroupId group;
        SlotId slot;
    };
    std::vector<HeldResponse> held;
    std::deque<PathId> errorRequests;
    std::thread errorDrainer;
    std::deque<QpEvent> events;
    std::unordered_map<ConnectionId, Link> links;
    std::unordered_map<MRHandle, Registration> regions;
    std::unordered_map<void*, Allocation> allocations;
    MRHandle nextHandle{1};
    std::uint32_t nextKey{1};
    using DiskKey = std::tuple<NodeId, KvnsId, ResolvedKey>;
    std::map<DiskKey, std::vector<std::byte>> disk;
    StatusCode Execute(const codec::Request&, NodeId, std::uint64_t nic, std::vector<IoResult>&);
    // The following helpers execute under mutex.
    void Publish(WRGroupId, SlotId, StatusCode, Range<const IoResult> = {});
    void CompleteLocal(const CQE&);
    void Reclaim(std::size_t count);
    void FlushHeld(const PathId*);
};
}  // namespace kv::v21
