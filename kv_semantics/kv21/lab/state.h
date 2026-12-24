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
    struct Link {
        NodeId node;
        NegotiatedPath path;
        std::optional<std::size_t> owner;
    };
    struct Allocation { MemType kind; std::size_t bytes; void* device; };
    struct DeviceRing { RingProgress progress{}; bool blocked{}; };

    State(Backend b, std::shared_ptr<LabControls> c) : backend(b), controls(std::move(c)) {}
    Backend backend;
    std::shared_ptr<LabControls> controls;
    IoLimits limits{};
    ConnectionOptions config{};
    BufferLayout layout{};
    std::vector<DeviceRing> device;
    std::mutex mutex;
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
    std::vector<std::uint8_t> writing;
    std::deque<QpEvent> events;
    std::unordered_map<ConnectionId, Link> links;
    std::unordered_map<MRHandle, Registration> regions;
    std::unordered_map<void*, Allocation> allocations;
    MRHandle nextHandle{1};
    std::uint32_t nextKey{1};
    using DiskKey = std::tuple<NodeId, KvnsId, ResolvedKey>;
    std::map<DiskKey, std::vector<std::byte>> disk;
    StatusCode Execute(const codec::Request&, std::size_t sender, std::vector<IoResult>&);
};
}  // namespace kv::v21
