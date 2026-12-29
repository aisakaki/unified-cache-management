// Host link shell. These settings belong to the dependency stubs.
// No device operation allocates memory, posts an IO or reports business success.
#pragma once

#include "kvclient/transport_provider.h"

namespace kvclient::test {

struct Provider final : TransportProvider {
    std::size_t qpCredit{};
    bool blockSlot{};
    bool responseReady{};
    bool rejectBind{};
    bool submitBusy{true};
    // The instance fixture keeps these descriptors alive through the identity checks.
    Range<const MemoryRegion> registeredInput{};
    const std::vector<RegisteredMemory>* registeredOutput{};
    Range<const RegisteredMemory> unregisteredInput{};

    StatusCode AcquireCommandResources(PathId, const SlotKey&, const SubBatch&,
                                       CommandResources&) override
    { return StatusCode::UNSUPPORTED; }
    Status Init(const IoLimits&, const ConnectionOptions&, const BufferLayout&) override
    {
        return {StatusCode::UNSUPPORTED, {}};
    }
    Status Shutdown() override { return {StatusCode::UNSUPPORTED, {}}; }
    Status CreateConnection(const ConnectionSpec&, NegotiatedPath&) override
    {
        return {StatusCode::UNSUPPORTED, {}};
    }
    Status DeleteConnection(ConnectionId) override { return {StatusCode::UNSUPPORTED, {}}; }
    Status WaitQPEvent(QpEvent&) override { return {StatusCode::UNSUPPORTED, {}}; }
    Status RequestQPError(PathId) override { return {StatusCode::UNSUPPORTED, {}}; }
    Status Malloc(std::size_t, MemType, MemAddr&) override
    {
        return {StatusCode::UNSUPPORTED, {}};
    }
    Status Free(MemType, MemAddr&) override { return {StatusCode::UNSUPPORTED, {}}; }
    Status RegisterRegions(Range<const MemoryRegion> regions, std::vector<RegisteredMemory>& out) override
    {
        registeredInput = regions;
        registeredOutput = &out;
        return {StatusCode::UNSUPPORTED, __func__};
    }
    Status UnregisterRegions(Range<const RegisteredMemory> regions) override
    {
        unregisteredInput = regions;
        return {StatusCode::UNSUPPORTED, __func__};
    }
    Status AsyncSend(const SealedGroup&, const MemAddr&, const MemAddr&) noexcept override
    {
        return {StatusCode::UNSUPPORTED, {}};
    }
};

}  // namespace kvclient::test
