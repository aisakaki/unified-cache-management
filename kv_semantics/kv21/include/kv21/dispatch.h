// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

#include "kv21/provider.h"
#include "kv21/tasks.h"

namespace kv::v21 {

struct SubBatch {
    PathRequest request;
    KvnsId kvns;
    CommandOptions options;
    Range<const ResolvedIo> io;  // Borrowed through SubmitBatch; staging owned by Worker.
    std::size_t realIoNum;
};
struct BatchLimit {
    Availability availability{Availability::Unknown};
    std::size_t limit{};  // min(config, disk, MTU, remaining IO). No debit.
    std::optional<Status> error;  // Permanent validation/layout error, not a transient stall.
};
enum class SubmitState { Unknown, Grouped, NoPath, NoCredit, SkipProbe, RolledBack };
enum class FlushReason { GroupFull, NoPackableIoAfterRound, InstanceWqeExhausted };
enum class FlushState { Unknown, Empty, HandedOff, Pending };
// Return the affected contexts even when an implicit flush also covered previous batches.
// Pending retains every admitted slot and debit for a later seal attempt.
struct FlushReport {
    FlushState state{FlushState::Unknown};
    Status status;
    std::vector<BatchRef> affected;
    // affected retains the unique command context for every probe too.
    std::vector<Probe> probes;
};
struct SubmitResult {
    SubmitState state{SubmitState::Unknown};
    Status status;
    FlushReport flush;
    // A peer may consume the last WQE while we already have a nonempty group.
    // Account for that earlier flush independently of the current command.
    FlushReport priorFlush{};
};
class NodeCredits {
public:
    virtual ~NodeCredits() = default;
    virtual Status AddNodeWQE(NodeId, std::size_t) noexcept = 0;
    virtual Status ReduceNodeWQE(NodeId, std::size_t) noexcept = 0;
};
class BatchSender {
public:
    virtual ~BatchSender() = default;
    virtual Availability HasAvailableConnection(const PathRequest&) const = 0;
    virtual BatchLimit GetBatchLimit(const PathRequest&) = 0;
    // The last successful query is private to this WorkerLooper. Submit consumes
    // it once, including on failure. Cancel when drafting lost its queue head.
    virtual SubmitResult SubmitBatch(const SubBatch&, const BatchRef&) = 0;
    virtual void CancelSelection() noexcept = 0;
    // Full / WQE exhaustion trigger immediately, even during SubmitBatch. The
    // Worker supplies end-of-round evidence. Empty groups are never published.
    virtual FlushReport Flush(FlushReason) = 0;
};
// Non-owning cursor into BufferManager storage. Invalid after seal or full rollback.
struct OpenGroup {
    WorkerId worker;
    GroupId id;
    WRGroupId wrGroupId;
    std::int32_t curAllocSlot{-1};
};
struct Reservation {
    GroupId sendGroup;
    SlotKey response;
    SGEBuffer* send;
    WriteRsp* writeRsp;
    std::uint64_t responseDeviceAddress;
};
struct Allocation {
    Status status;
    std::size_t allocated;  // Valid prefix only. Exactly this many WQEs charged.
    bool exhaustedWqe;      // Last credit taken, or IN_PROGRESS to flush a nonempty group first.
};
struct CommandMeta {
    SlotId id;
    PathId path;
    std::size_t ioNum;
    bool signaled;
};
struct CommandRecord {
    QpDebit debit;
    Command command;
    BatchRef batch;  // Probe uses the command terminal only, without business slices.
    std::optional<Probe> probe;
    bool errorRequested{};  // Sole scanner, retained until a real terminal response.
};
struct ResponseView {
    WRGroupId id;
    std::size_t slotNum;
    std::size_t rspNum;
    const WRGroup* image;
    TimePoint sendTime{};
    const std::byte* responseBitmap;  // 128 bytes, processed slots only.
};
// Completion owns the host table. Pipeline can bind and undo unpublished
// commands only. The scanner alone resolves and detaches published records.
class ResponseSlots {
public:
    virtual ~ResponseSlots() = default;
    // Borrow the empty debit field until admission. Once CM fills it, only
    // completion may detach this command or release any of its credits.
    virtual Status Associate(SlotKey, CommandRecord&&, QpDebit*& draft) = 0;
    virtual CommandRecord WithdrawDraft(SlotKey) = 0;  // Only before a successful QP debit.
};
class Buffers {
public:
    virtual ~Buffers() = default;
    // Physical slots and publication metadata, never a BatchRef or a QP debit.
    virtual bool IsReserved(SlotKey) const = 0;
    virtual bool NextPublished(std::size_t scanner, std::size_t scannerCount,
                               std::int64_t& cursor, ResponseView&) = 0;
    virtual void MarkProcessed(SlotKey) = 0;  // Called by the sole group scanner.
    virtual const BufferLayout& Layout() const = 0;
    virtual Status AllocateSGEGroup(WorkerId, OpenGroup&) = 0;
    // Requests that cannot fit even after all published commands complete
    // are invalid: this producer cannot seal its own group while blocked.
    // BM polls for the entire contiguous prefix. On IN_PROGRESS with zero
    // allocated and exhaustedWqe, Pipeline flushes first and continues the same
    // submission on a fresh group. No re-selection, re-debit or Worker retry.
    virtual Allocation AllocateSGEBuffer(OpenGroup&, Range<Reservation> out) = 0;
    virtual Status PayloadLimit(Command, std::size_t mtuBytes, std::size_t& ioCount) const = 0;
    virtual Status Encode(const SubBatch&, const CommandMeta&, Range<const MrUse>,
                          const Reservation&) = 0;
    // Undo only the unadmitted draft at the tail of the current group, including its WQEs.
    virtual void Rollback(OpenGroup&, Range<const Reservation>) noexcept = 0;
    // Failure leaves tail unchanged. Success publishes tail. No new fallible work
    // between successful seal and AsyncSend; post-publication undo is undefined.
    virtual Status SealSGEGroup(OpenGroup&, SealedGroup&) = 0;
    virtual void ReleaseInflightWQE() noexcept = 0;
    // Delegate to the selected provider. Reclaim needs both settlement and stopped writers.
    virtual Status CheckWritersStopped(WRGroupId) const = 0;
    virtual Status ReleaseWRGroup(WRGroupId) = 0;
};

}  // namespace kv::v21
