#include "instance.h"
#include "kv21/cpu.h"
#include "kv21/npu.h"

#include <type_traits>

namespace kv::v21 {
static_assert(std::is_convertible_v<Scheduler*, KvClient*>);
static_assert(std::is_convertible_v<ConnectionManager*, SnapshotSource*>);
static_assert(std::is_convertible_v<Worker*, ViewListener*>);
static_assert(std::is_convertible_v<Worker*, NodeCredits*>);
static_assert(std::is_signed_v<decltype(IoLimits::maxInflightNode)>);
static_assert(std::is_same_v<decltype(ResponseView::sendTime), TimePoint>);
static_assert(std::is_same_v<decltype(&Provider::RequestQPError), Status (Provider::*)(PathId)>);
static_assert(!std::is_abstract_v<Worker> && !std::is_abstract_v<ConnectionManager>);
static_assert(!std::is_convertible_v<BufferManager*, ResponseSlots*>);
static_assert(std::is_convertible_v<BufferManager*, Buffers*>);
static_assert(std::is_convertible_v<WriteRspLooper*, ResponseSlots*>);
static_assert(!std::is_abstract_v<WriteRspLooper> && !std::is_abstract_v<SendPipeline>);
static_assert(std::is_convertible_v<Router::Builder*, RouteBuilder*>);
static_assert(std::is_constructible_v<ConnectionManager, Provider&, Worker&>);
static_assert(std::is_constructible_v<WriteRspLooper, ConnectionManager&, BufferManager&, Worker&, Provider&>);
static_assert(std::is_constructible_v<SendPipeline, WorkerId, const IoLimits&, ConnectionManager&,
                                      BufferManager&, WriteRspLooper&, Provider&, Worker&>);
static_assert(std::is_constructible_v<Scheduler, InstanceServices&, ConnectionManager&, Worker&, Provider&>);
static_assert(std::is_constructible_v<ViewManager, Router::Builder&, LocalViewExchange*>);
static_assert(std::is_convertible_v<SendPipeline*, BatchSender*>);
static_assert(std::is_convertible_v<CpuProvider*, Provider*> && std::is_convertible_v<NpuProvider*, Provider*>);
static_assert(!std::is_abstract_v<Router> && !std::is_abstract_v<BufferManager>);
static_assert(!std::is_abstract_v<CpuProvider> && !std::is_abstract_v<NpuProvider>);
static_assert(!std::is_abstract_v<Instance> && !std::is_abstract_v<Worker>);
static_assert(!std::is_abstract_v<Scheduler> && !std::is_abstract_v<ConnectionManager>);
static_assert(sizeof(ResolvedKey) == 16);
static_assert(!std::is_copy_constructible_v<QpDebit> && std::is_move_constructible_v<QpDebit>);
static_assert(!std::is_copy_constructible_v<CommandRecord>);
static_assert(std::is_same_v<decltype(BatchSlice::batch), BatchRef>);
static_assert(std::is_same_v<decltype(SubTask::probeCompletion), BatchRef>);
static_assert(std::is_same_v<decltype(CommandRecord::batch), BatchRef>);
static_assert(std::is_same_v<decltype(Task::snapshot), SnapshotRef>);
static_assert(std::is_same_v<decltype(ResolvedIo::buffer), Buffer>);
static_assert(std::is_convertible_v<Scheduler*, SchedulerEvents*>);
static_assert(std::is_convertible_v<ConnectionManager*, ViewListener*>);
static_assert(std::is_convertible_v<Worker*, TransportIngress*>);
static_assert(std::is_same_v<decltype(&BatchSender::Flush),
                             FlushReport (BatchSender::*)(FlushReason)>);
static_assert(std::is_same_v<ResolvedKey, BinaryKey>);
static_assert(std::is_same_v<decltype(RingPosition::groupId), GroupId>);
static_assert(std::is_same_v<decltype(SlotKey::wrGroupId), std::uint32_t>);
static_assert(std::is_same_v<decltype(SlotKey::slotId), std::uint16_t>);
static_assert(kSlotsPerGroup == 1024 && kResponseRatio == 4);
static_assert(std::is_same_v<decltype(&Worker::Start),
                             Status (Worker::*)(const IoLimits&, SchedulerEvents&,
                                                std::vector<std::unique_ptr<BatchSender>>)>);
static_assert(std::is_same_v<decltype(&BatchSender::SubmitBatch),
                             SubmitResult (BatchSender::*)(const SubBatch&, const BatchRef&)>);
static_assert(std::is_same_v<decltype(&BatchSender::CancelSelection),
                             void (BatchSender::*)() noexcept>);
static_assert(std::is_same_v<decltype(&ResponseSlots::Associate),
                             Status (ResponseSlots::*)(SlotKey, CommandRecord&&, QpDebit*&)>);
static_assert(std::is_same_v<decltype(std::declval<ResponseSlots&>().WithdrawDraft({})), CommandRecord>);
static_assert(std::is_same_v<decltype(&Buffers::IsReserved), bool (Buffers::*)(SlotKey) const>);
template<class T, class = void>
struct ExposesPath : std::false_type {};
template<class T>
struct ExposesPath<T, std::void_t<decltype(std::declval<T&>().path)>> : std::true_type {};
static_assert(!ExposesPath<BatchLimit>::value && !ExposesPath<SubBatch>::value);
static_assert(std::is_same_v<decltype(std::declval<SnapshotSource&>().GetSnapshot(
                                 kInvalidEpoch, std::declval<SnapshotRef&>())), Status>);
static_assert(std::is_same_v<decltype(InputRequest::context), IoContext>);
static_assert(std::is_same_v<decltype(Task::result), TaskResult>);
static_assert(std::is_same_v<decltype(std::declval<Instance&>().Client()), KvClient&>);
static_assert(std::is_same_v<decltype(&Provider::AsyncSend),
                             Status (Provider::*)(const SealedGroup&, const MemAddr&,
                                                  const MemAddr&) noexcept>);
}  // namespace kv::v21
