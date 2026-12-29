// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include "kvclient/cpu_provider.h"
#include "stubs/provider.h"

namespace kvclient {

struct CpuProviderImpl : test::Provider {};
CpuProvider::CpuProvider() : impl_(std::make_unique<CpuProviderImpl>()) {}
CpuProvider::~CpuProvider() = default;
StatusCode CpuProvider::AcquireCommandResources(PathId path, const SlotKey& key,
                                                const SubBatch& batch, CommandResources& keys)
{
    return impl_->AcquireCommandResources(path, key, batch, keys);
}
bool CpuProvider::TryConfirm(WRGroupId, SlotId, PathId) noexcept { return true; }
std::shared_ptr<const std::atomic<bool>> CpuProvider::DrainFlag(PathId) { return {}; }
Status CpuProvider::Init(const IoLimits& limits, const ConnectionOptions& options,
                         const BufferLayout& layout)
{
    return impl_->Init(limits, options, layout);
}
Status CpuProvider::Shutdown() { return impl_->Shutdown(); }
Status CpuProvider::CreateConnection(const ConnectionSpec& spec, NegotiatedPath& path)
{
    return impl_->CreateConnection(spec, path);
}
Status CpuProvider::DeleteConnection(ConnectionId id) { return impl_->DeleteConnection(id); }
Status CpuProvider::WaitQPEvent(QpEvent& event) { return impl_->WaitQPEvent(event); }
Status CpuProvider::RequestQPError(PathId path) { return impl_->RequestQPError(path); }
Status CpuProvider::Malloc(std::size_t bytes, MemType type, MemAddr& address)
{
    return impl_->Malloc(bytes, type, address);
}
Status CpuProvider::Free(MemType type, MemAddr& address) { return impl_->Free(type, address); }
Status CpuProvider::RegisterRegions(Range<const MemoryRegion> regions,
                                    std::vector<RegisteredMemory>& out)
{
    return impl_->RegisterRegions(regions, out);
}
Status CpuProvider::UnregisterRegions(Range<const RegisteredMemory> regions)
{
    return impl_->UnregisterRegions(regions);
}
Status CpuProvider::AsyncSend(const SealedGroup& group, const MemAddr& mirror,
                              const MemAddr& share) noexcept
{
    return impl_->AsyncSend(group, mirror, share);
}

}  // namespace kvclient
