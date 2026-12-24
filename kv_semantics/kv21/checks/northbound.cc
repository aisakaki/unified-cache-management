// Compile-only SDK probes. No KvClient, business implementation or runtime writeback.
#include "kv_client.h"
#include <type_traits>
#include <utility>

namespace kv::v21 {
using Keys = const std::vector<CacheKey>&;
using BuffersIn = const std::vector<KVBuffer>&;
using Context = IoContext&;
using KeyCall = Status (KvClient::*)(std::string, Keys, TaskId&, Context);
using DataCall = Status (KvClient::*)(std::string, BuffersIn, TaskId&, Context);
using QueryCall = Status (KvClient::*)(std::string, Keys, TaskId&, Context, QueryMode);

static_assert(sizeof(BinaryKey) == 16);
static_assert(std::is_same_v<decltype(CacheKey::FromBytes(BinaryKey{})), CacheKey>);
static_assert(std::is_same_v<decltype(KVBuffer::key), CacheKey>);
static_assert(std::is_same_v<decltype(&KvClient::QueryAsync), QueryCall>);
static_assert(std::is_same_v<decltype(&KvClient::DeleteAsync), KeyCall>);
static_assert(std::is_same_v<decltype(&KvClient::LoadAsync), DataCall>);
static_assert(std::is_same_v<decltype(&KvClient::StoreAsync), DataCall>);
static_assert(std::is_same_v<decltype(&KvClient::LoadAsyncWithConsistence), DataCall>);
static_assert(std::is_same_v<decltype(std::declval<KvClient&>().QueryAsync(
                                 {}, std::declval<Keys>(), std::declval<TaskId&>(),
                                 std::declval<Context>())), Status>);  // Default QueryMode.
static_assert(std::is_same_v<decltype(IoContext::epoch), std::uint64_t>);
using EpochRef = decltype((std::declval<Context>().epoch));
static_assert(std::is_assignable_v<EpochRef, std::uint64_t>);
static_assert(!std::is_invocable_v<DataCall, KvClient&, std::string, BuffersIn,
                                   TaskId&, const IoContext&>);
static_assert(!std::is_invocable_v<KeyCall, KvClient&, std::string, Keys, TaskId&, IoContext&&>);
}  // namespace kv::v21
