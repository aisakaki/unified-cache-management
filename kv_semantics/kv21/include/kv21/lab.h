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
    std::atomic<bool> pauseSender{false}, pauseKernel{false};
    // One-based command index. Hold the remote response after SQ posting, not the sender.
    std::atomic<std::size_t> holdResponseAt{0}, failCQEAt{0};
    std::atomic<std::size_t> heldResponses{0}, qpErrorRequests{0}, flushed{0};
    std::atomic<std::size_t> localCQEs{0}, errorCQEs{0}, sqOutstanding{0}, sqReclaimed{0};
    std::atomic<std::size_t> postErrors{0}, npuCQPolls{0};
    std::atomic<std::size_t> kernelLaunches{0}, kernelExits{0}, pendingEvents{0}, tailRefreshes{0};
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
    Status RequestQPError(PathId) override;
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
    virtual void ReleaseRead(const SealedGroup&, RingBuffer&, bool consumed) = 0;
private:
    void DrainErrors();
    void Sender(std::size_t);
    void CQELooper(WorkerId);
    void Kernel(std::size_t core);
    void Consume(const SealedGroup&, std::size_t sender, const SGEGroup* image);
};
}  // namespace kv::v21
