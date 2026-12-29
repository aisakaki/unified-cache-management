// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include "kvclient/npu_provider.h"
#include "provider/npu/device.h"
#include "stubs/provider.h"

namespace kvclient {

struct NpuProviderImpl : test::Provider {};
NpuProvider::NpuProvider() : impl_(std::make_unique<NpuProviderImpl>()) {}
NpuProvider::~NpuProvider() = default;
StatusCode NpuProvider::AcquireCommandResources(PathId path, const SlotKey& key,
                                                const SubBatch& batch, CommandResources& keys)
{ return impl_->AcquireCommandResources(path, key, batch, keys); }
Status NpuProvider::Init(const IoLimits& limits, const ConnectionOptions& options,
                         const BufferLayout& layout)
{
    return impl_->Init(limits, options, layout);
}
Status NpuProvider::Shutdown() { return impl_->Shutdown(); }
Status NpuProvider::CreateConnection(const ConnectionSpec& spec, NegotiatedPath& path)
{
    return impl_->CreateConnection(spec, path);
}
Status NpuProvider::DeleteConnection(ConnectionId id) { return impl_->DeleteConnection(id); }
Status NpuProvider::WaitQPEvent(QpEvent& event) { return impl_->WaitQPEvent(event); }
Status NpuProvider::RequestQPError(PathId path) { return impl_->RequestQPError(path); }
Status NpuProvider::Malloc(std::size_t bytes, MemType type, MemAddr& address)
{
    return impl_->Malloc(bytes, type, address);
}
Status NpuProvider::Free(MemType type, MemAddr& address) { return impl_->Free(type, address); }
Status NpuProvider::RegisterRegions(Range<const MemoryRegion> regions,
                                    std::vector<RegisteredMemory>& out)
{
    return impl_->RegisterRegions(regions, out);
}
Status NpuProvider::UnregisterRegions(Range<const RegisteredMemory> regions)
{
    return impl_->UnregisterRegions(regions);
}
Status NpuProvider::AsyncSend(const SealedGroup& group, const MemAddr& mirror,
                              const MemAddr& share) noexcept
{
    return impl_->AsyncSend(group, mirror, share);
}

void AivSender::Run(AivRing*, std::size_t, const DeviceResources&) {}

}  // namespace kvclient
