// Host-only test harness. Never advertise the model as a usable hardware backend.
#pragma once
#include "kv21/provider.h"
#include <atomic>

namespace kv::v21 {
class CpuProvider;
class NpuProvider;

struct LabControls {
    static Status InjectEvent(CpuProvider&, QpEvent);
    static Status InjectEvent(NpuProvider&, QpEvent);

    std::atomic<std::uint32_t> delayMs{0};
    std::atomic<bool> pauseSender{false};
    std::atomic<std::size_t> failAsyncAt{0}, senderPaused{0};
    std::atomic<std::size_t> failConnect{0}, failNic{0}, failPostAt{0}, busyAt{0}, failH2DAt{0};
    std::atomic<bool> reverseReplies{false}, duplicate{false};
    std::atomic<std::size_t> groups{0}, commands{0}, ios{0}, responses{0}, failed{0}, probes{0};
    std::atomic<std::size_t> doorbells{0}, signaled{0}, tailCopies{0}, headCopies{0}, h2d{0};
    std::atomic<std::size_t> writers{0}, mappings{0}, connections{0}, disconnects{0};
    std::atomic<std::size_t> linksAtShutdown{0}, eventsConsumed{0};
    std::atomic<ConnectionId> lastCreated{0};
    std::atomic<std::size_t> duplicateRejected{0}, allocated{0}, pathErrors{0}, maxBatch{0};
};

// Shared fake NIC / remote disk used by the independent CPU and NPU host models.
// A null control block requests real hardware and fails explicitly.
class LabProvider : public Provider {
public:
    ~LabProvider() override;
    Status Init(const IoLimits&, const ConnectionOptions&) override;
    Status Start(const BufferLayout&) override;
    Status Quiesce() override;
    Status Shutdown() override;
    Status CreateConnection(const ConnectionSpec&, NegotiatedPath&) override;
    Status DeleteConnection(ConnectionId) override;
    Status PollQPEvent(QpEvent&) override;
    Status CheckWritersStopped(WRGroupId) const override;
    Status Malloc(std::size_t, MemType, MemAddr&) override;
    Status Free(MemType, MemAddr&) override;
    Status RegisterRegions(Range<const MemoryRegion>, std::vector<RegisteredMemory>&,
                           std::vector<RegistrationOutcome>&) override;
    Status UnregisterRegions(Range<const RegisteredMemory>,
                             std::vector<RegistrationOutcome>&) override;
    Status ResolveMemory(const SelectedPath&, Range<const Buffer>, Range<MrUse>) const override;
    Status AsyncSend(const SealedGroup&, const MemAddr&, const MemAddr&) noexcept override;
    Status InjectEvent(QpEvent);

protected:
    LabProvider(Backend, std::shared_ptr<LabControls>);
    struct State;
    std::unique_ptr<State> state_;
    // Only called by the sender owning this worker. A null image means confirmed failure.
    virtual const SGEGroup* Stage(const SealedGroup&, RingBuffer&) = 0;
    virtual void ReleaseRead(const SealedGroup&, RingBuffer&) = 0;
private:
    void Sender(std::size_t);
    void Consume(const SealedGroup&, std::size_t sender);
};
}  // namespace kv::v21
