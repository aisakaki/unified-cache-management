#include "kv21/dispatch.h"

namespace {
using namespace kv;
using namespace kv::v21;

// Test-only failure injection, no simulated transport success.
class MissingVersion final : public SnapshotSource {
public:
    Status GetSnapshot(std::uint64_t epoch, SnapshotRef&) const override
    {
        return Status::Error(epoch == 41 ? StatusCode::NOT_FOUND : StatusCode::NOT_INITIALIZED,
                             "injected snapshot failure");
    }
};
class BlockedSender final : public BatchSender {
public:
    Availability HasAvailableConnection(const PathRequest&) const override { return Availability::NoCredit; }
    BatchLimit GetBatchLimit(const PathRequest&) override
    {
        return {Availability::NoCredit, 0, std::nullopt};
    }
    void CancelSelection() noexcept override {}
    SubmitResult SubmitBatch(const SubBatch&, const BatchRef&) override
    {
        return {SubmitState::NoCredit, Status::Error(StatusCode::RESOURCE_BUSY, "injected"), {}};
    }
    FlushReport Flush(FlushReason) override
    {
        return {FlushState::Pending, Status::Error(StatusCode::IO_ERROR, "injected"), {}, {}};
    }
};
}  // namespace

int main()
{
    BinaryKey a16{};
    BinaryKey b16{};
    a16[15] = std::byte{0x31};
    b16[15] = std::byte{0x32};
    const auto first = CacheKey::FromBytes(a16);
    const auto second = CacheKey::FromBytes(b16);
    if (first == second || !first.TryGetBinaryKey() || *first.TryGetBinaryKey() != a16) {
        return 7;
    }
    MissingVersion missing;
    const SnapshotSource& snapshots = missing;
    SnapshotRef out;
    if (snapshots.GetSnapshot(41, out).code != StatusCode::NOT_FOUND || out) { return 1; }
    BlockedSender blocked;
    BatchSender& port = blocked;
    IoLimits limits{};
    if (limits.maxInflightNode != 32 || limits.ioSendTimeout != std::chrono::milliseconds(1000)) {
        return 8;
    }
    if (port.HasAvailableConnection({10, Command::Load, {}}) != Availability::NoCredit) { return 9; }
    const auto limit = port.GetBatchLimit({10, Command::Load, std::nullopt});
    if (limit.availability != Availability::NoCredit || limit.limit != 0) { return 2; }
    if (port.SubmitBatch({}, {}).state != SubmitState::NoCredit) { return 3; }
    for (auto reason : {FlushReason::GroupFull, FlushReason::NoPackableIoAfterRound,
                        FlushReason::InstanceWqeExhausted}) {
        if (port.Flush(reason).state != FlushState::Pending) { return 4; }
    }

    // Two independent readers must be able to retain one result after slot detachment.
    auto batch = std::make_shared<SubBatchContext>();
    std::weak_ptr<SubBatchContext> observed = batch;
    BatchSlice a{batch, 0, 16, 1};
    BatchSlice b{batch, 1, 0, 15};
    batch.reset();
    a.batch.reset();
    if (observed.expired() || b.batch->completed.load()) { return 5; }
    b.batch.reset();
    if (!observed.expired()) { return 6; }
    return 0;
}
