// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include <cstring>
#include <type_traits>
#include <vector>
#include "buffer/host_wire.h"
#include "buffer/kv_codec.h"
#include "buffer/kv_protocol.h"
#include "test_check.h"

namespace {

using namespace kvclient;
using namespace kvclient::hostwire;

// Compare the slot with an independently constructed protocol request.
template <class Request, class Protocol>
void Compare(Command command, std::uint16_t limit)
{
    Protocol protocol;
    Request request;
    request.rflag = true;
    request.response_buffer_addr = 0x123456789abcdef0ULL;
    request.response_mr_key = 0xaabbccdd;
    if constexpr (std::is_same_v<Request, kv::KvExistRequest>) { request.sc = true; }

    SGEBuffer slot{};
    REQUIRE(limit <= Limit(command, sizeof(slot.payload)));
    std::vector<ResolvedIo> ios(limit);
    std::vector<const ResolvedIo*> refs(limit);
    SubBatch batch{};
    batch.request.command = command;
    std::vector<std::uint32_t> rkeys;
    for (std::uint16_t n = 1; n <= limit; ++n) {
        request.cid = 0x8000 + n;
        batch.realIoNum = n;
        refs[n - 1] = &ios[n - 1];
        batch.io = {refs.data(), n};
        if constexpr (!std::is_same_v<Request, kv::KvKeepAliveRequest>) {
            request.kv_ns_id = 0x12345678;
            request.batch_number = n;
            batch.kvns = request.kv_ns_id;
            BinaryKey key{};
            for (std::size_t j = 0; j < key.size(); ++j) {
                key[j] = static_cast<std::byte>(17 * j + n);
            }
            auto& io = ios[n - 1];
            io.key = key;
            if constexpr (std::is_same_v<Request, kv::KvBatchStoreRequest> ||
                          std::is_same_v<Request, kv::KvBatchRetrieveRequest>) {
                auto& entry = request.entries.emplace_back();
                entry.key = key;
                entry.offset = 0x10203040U + n;
                entry.buffer_addr = 0x9988776655443300ULL + n;
                entry.length = 0x1000000U - n;
                entry.mr_key = 0x89abcdefU + n;
                rkeys.push_back(entry.mr_key);
                io.offset = entry.offset;
                io.buffer.region.addr = entry.buffer_addr;
                io.buffer.region.size = entry.length;
            } else {
                request.keys.push_back(key);
            }
        }

        const auto bytes = protocol.PackedSize(request);
        std::uint32_t expected[sizeof(slot.payload) / 4]{};
        REQUIRE(bytes <= sizeof(expected));
        REQUIRE(protocol.PackSqe(request, expected).ok());
        REQUIRE(protocol.VerifyPackedBuffer(expected, bytes).ok());

        std::memset(slot.payload, 0xff, sizeof(slot.payload));
        CommandResources keys{
            request.cid, request.response_mr_key, {rkeys.data(), rkeys.size()}
        };
        REQUIRE(Encode(batch, request.response_buffer_addr, keys, slot) == StatusCode::OK);
        REQUIRE(SendBytes(slot) == bytes && SqeSize(slot) == bytes);
        REQUIRE(std::memcmp(slot.payload, expected, bytes) == 0);
    }
}

void AbortRequestWire()
{
    kv::KvAbortRequest request;
    request.cid = 0x1234;
    request.target_cid = 0xabcd;
    request.target_sqid = 3;
    request.response_buffer_addr = 0x123456789abcdef0ULL;
    request.response_mr_key = 0x89abcdefU;

    kv::KvAbortProtocol protocol;
    std::uint32_t packed[kv::kSqeDwordCount]{};
    REQUIRE(protocol.PackedSize(request) == kv::kSqeHeaderBytes);
    REQUIRE(protocol.PackSqe(request, packed).ok());
    REQUIRE(packed[0] == ((std::uint32_t{request.cid} << 16) | (kv::kFixedBits << 14) |
                          (1U << 13) | static_cast<std::uint32_t>(kv::KvOpcode::Abort)));
    REQUIRE(packed[1] == ((std::uint32_t{request.target_cid} << 16) | request.target_sqid));
    REQUIRE(packed[2] == 0 && packed[3] == 0x9abcdef0U && packed[4] == 0x12345678U);
    REQUIRE(packed[5] == request.response_mr_key);
    for (std::size_t i = 6; i < kv::kSqeDwordCount; ++i) { REQUIRE(packed[i] == 0); }
    REQUIRE(protocol.VerifyPackedBuffer(packed, kv::kSqeHeaderBytes).ok());

    auto invalid = packed;
    invalid[1] = request.target_sqid;
    REQUIRE(!protocol.VerifyPackedBuffer(invalid, kv::kSqeHeaderBytes).ok());
    invalid = packed;
    invalid[2] = 1;
    REQUIRE(!protocol.VerifyPackedBuffer(invalid, kv::kSqeHeaderBytes).ok());
    request.target_cid = request.cid;
    REQUIRE(protocol.PackSqe(request, packed).ok());
    request.target_cid = 0;
    REQUIRE(!protocol.PackSqe(request, packed).ok());
}

}  // namespace

int main()
{
    // 731 SQEs, through the maximum supported count for every opcode.
    Compare<kv::KvBatchStoreRequest, kv::KvBatchStoreProtocol>(Command::Store, 110);
    Compare<kv::KvBatchRetrieveRequest, kv::KvBatchRetrieveProtocol>(Command::Load, 110);
    Compare<kv::KvExistRequest, kv::KvExistProtocol>(Command::Exist, 256);
    Compare<kv::KvDeleteRequest, kv::KvDeleteProtocol>(Command::Delete, 254);
    Compare<kv::KvKeepAliveRequest, kv::KvKeepAliveProtocol>(Command::KeepAlive, 1);
    AbortRequestWire();
}
