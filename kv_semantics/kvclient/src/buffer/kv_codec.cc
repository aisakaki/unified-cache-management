// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include "kv_codec.h"
#include <cstring>
#include <new>
#include <type_traits>

namespace kvclient::hostwire {
namespace {

static_assert(sizeof(ResolvedKey) == kv::kKeyEntrySizeBytes && sizeof(ResolvedKey) == 16);
static_assert(kSqeHeader + kv::kMaxBatchNumber * kv::kBatchEntrySizeBytes <=
              sizeof(SGEBuffer::payload));
static_assert(kv::kMaxDeleteBatchNumber <= kv::kMaxExistBatchNumber);
static_assert(kSqeHeader + kv::kMaxExistBatchNumber * sizeof(ResolvedKey) <=
              sizeof(SGEBuffer::payload));
static_assert(kCqeHeader + (kv::kMaxBatchNumber + 1) / 2 <= sizeof(WriteRsp::payload));
static_assert(kCqeHeader + (kv::kMaxExistBatchNumber + 7) / 8 <= sizeof(WriteRsp::payload));

// Each Worker reuses its request vectors. Only the packed SQE survives the call.
template <class Request, class Protocol>
StatusCode Pack(const SubBatch& batch, std::uintptr_t address, const CommandResources& keys,
                SGEBuffer& slot)
{
    thread_local Request request;
    request.cid = keys.token;
    request.rflag = true;
    request.response_buffer_addr = address;
    request.response_mr_key = keys.replyRkey;
    if constexpr (!std::is_same_v<Request, kv::KvKeepAliveRequest>) {
        request.kv_ns_id = batch.kvns;
        request.batch_number = static_cast<std::uint16_t>(batch.realIoNum);
        request.allowZeroKeys = keys.allowZeroKeys;
        if constexpr (std::is_same_v<Request, kv::KvExistRequest> ||
                      std::is_same_v<Request, kv::KvDeleteRequest>) {
            if constexpr (std::is_same_v<Request, kv::KvExistRequest>) { request.sc = true; }
            request.keys.resize(batch.realIoNum);
            for (std::size_t i = 0; i < batch.realIoNum; ++i) {
                request.keys[i] = batch.io.data[i]->key;
            }
        } else {
            request.entries.resize(batch.realIoNum);
            for (std::size_t i = 0; i < batch.realIoNum; ++i) {
                auto& entry = request.entries[i];
                const auto& io = *batch.io.data[i];
                if (io.buffer.region.size > 0xffffffU) { return StatusCode::INVALID_ARGUMENT; }
                entry.key = io.key;
                entry.offset = io.offset;
                entry.buffer_addr = io.buffer.region.addr;
                entry.length = static_cast<std::uint32_t>(io.buffer.region.size);
                entry.mr_key = keys.dataRkeys.data[i];
            }
        }
    }
    Protocol protocol;
    const auto bytes = protocol.PackedSize(request);
    if (bytes > sizeof(slot.payload)) { return StatusCode::INVALID_ARGUMENT; }
    std::memset(slot.payload, 0, kSqeHeader);
    const auto status = protocol.PackSqe(request, reinterpret_cast<std::uint32_t*>(slot.payload));
    if (status.ok()) { Write(slot.meta, kSendBytes, static_cast<std::uint16_t>(bytes)); }
    return status.code;
}

StatusCode CommandStatus(unsigned raw) noexcept
{
    if (!raw) { return StatusCode::OK; }
    const auto code = static_cast<StatusCode>(0x10000U | raw);
    switch (code) {
        case StatusCode::CQE_INVALID_COMMAND_OPCODE:
        case StatusCode::CQE_INVALID_FIELD_IN_COMMAND:
        case StatusCode::CQE_INTERNAL_ERROR:
        case StatusCode::CQE_WRITE_FAULT:
        case StatusCode::CQE_UNRECOVERED_READ_ERROR:
        case StatusCode::CQE_KEY_NOT_EXIST:
        case StatusCode::CQE_OUT_OF_CREATE_SIZE:
        case StatusCode::CQE_IO_TIMEOUT:
        case StatusCode::CQE_KEY_ALREADY_EXISTED:
        case StatusCode::CQE_RESOURCE_BUSY:
        case StatusCode::CQE_CHECK_RESULT_BUFFER: return code;
        default: return StatusCode::IO_ERROR;
    }
}

StatusCode DataStatus(unsigned raw) noexcept
{
    switch (raw) {
        case 0: return StatusCode::OK;
        case 1: return StatusCode::ENTRY_RETRY_ADVISED;
        case 2: return StatusCode::ENTRY_NO_RETRY_ADVISED;
        case 3: return StatusCode::ENTRY_KEY_NOT_FOUND;
        case 4: return StatusCode::ENTRY_DATA_NOT_EXIST;
        default: return StatusCode::IO_ERROR;
    }
}

}  // namespace

StatusCode Encode(const SubBatch& batch, std::uintptr_t replyAddress, const CommandResources& keys,
                  SGEBuffer& slot) noexcept
{
    const auto command = batch.request.command;
    const auto count = batch.realIoNum;
    if (!keys.token || !count || count > Limit(command, sizeof(slot.payload)) ||
        (command != Command::KeepAlive && (!batch.io.data || batch.io.size < count)) ||
        (Data(command) ? !keys.dataRkeys.data || keys.dataRkeys.size != count
                       : keys.dataRkeys.size != 0)) {
        return StatusCode::INVALID_ARGUMENT;
    }
    try {
        switch (command) {
            case Command::Store:
                return Pack<kv::KvBatchStoreRequest, kv::KvBatchStoreProtocol>(batch, replyAddress,
                                                                               keys, slot);
            case Command::Load:
                return Pack<kv::KvBatchRetrieveRequest, kv::KvBatchRetrieveProtocol>(
                    batch, replyAddress, keys, slot);
            case Command::Delete:
                return Pack<kv::KvDeleteRequest, kv::KvDeleteProtocol>(batch, replyAddress, keys,
                                                                       slot);
            case Command::Exist:
                return Pack<kv::KvExistRequest, kv::KvExistProtocol>(batch, replyAddress, keys,
                                                                     slot);
            case Command::KeepAlive:
                return Pack<kv::KvKeepAliveRequest, kv::KvKeepAliveProtocol>(batch, replyAddress,
                                                                             keys, slot);
            default: return StatusCode::UNSUPPORTED;
        }
    } catch (const std::bad_alloc&) {
        return StatusCode::RESOURCE_BUSY;
    }
}

StatusCode Decode(const WriteRsp& slot, Range<IoResult> out) noexcept
{
    const auto command = Op(slot.meta);
    const auto count = Read<std::uint16_t>(slot.meta, kCount);
    // The last 4-bit result may require a DWORD read. Never read past the 71-byte reply.
    std::uint32_t raw[(sizeof(slot.payload) + 3) / 4]{};
    std::memcpy(raw, Reply(slot), sizeof(slot.payload));
    StatusCode code = StatusCode::IO_ERROR;
    thread_local kv::KvResponse response;
    try {
        auto unpack = [&](auto protocol, std::size_t limit) {
            return count <= limit && protocol.UnpackCqe(raw, count, response).ok();
        };
        bool ok = false;
        switch (command) {
            case Command::Store:
                ok = unpack(kv::KvBatchStoreProtocol{}, kv::kMaxBatchNumber);
                break;
            case Command::Load:
                ok = unpack(kv::KvBatchRetrieveProtocol{}, kv::kMaxBatchNumber);
                break;
            case Command::Delete:
                ok = unpack(kv::KvDeleteProtocol{}, kv::kMaxDeleteBatchNumber);
                break;
            case Command::Exist:
                ok = unpack(kv::KvExistProtocol{}, kv::kMaxExistBatchNumber);
                break;
            case Command::KeepAlive: ok = unpack(kv::KvKeepAliveProtocol{}, 1); break;
            default: break;
        }
        if (ok) { code = CommandStatus(response.status); }
    } catch (const std::bad_alloc&) {
        code = StatusCode::RESOURCE_BUSY;
    }
    if (command == Command::KeepAlive) { return code; }
    if (!out.data || out.size < count) { return StatusCode::INVALID_ARGUMENT; }
    for (std::size_t i = 0; i < count; ++i) {
        auto& result = out.data[i];
        result = {};
        result.code = code;
        if (code == StatusCode::CQE_CHECK_RESULT_BUFFER) {
            const auto entry = response.result_buffer[i];
            if (Data(command)) {
                result.code = DataStatus(entry);
            } else if (command == Command::Exist) {
                result.code = StatusCode::OK;
                result.exists = entry != 0;
            } else {
                result.code = entry ? StatusCode::ENTRY_DELETE_FAILED : StatusCode::OK;
            }
        } else if (code == StatusCode::OK && command == Command::Exist) {
            result.exists = true;
        }
    }
    return code;
}

}  // namespace kvclient::hostwire
