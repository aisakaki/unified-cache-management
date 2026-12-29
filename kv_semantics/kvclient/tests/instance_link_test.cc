#include "instance.h"
#include "stubs/provider.h"

using namespace kvclient;

// Each dependency returns its method name so swapped forwards fail even with the same status.
static bool Reached(const Status& status, const char* method)
{
    return status.code == StatusCode::UNSUPPORTED && status.message == method;
}

int main()
{
    std::vector<MemoryRegion> regions(2);
    std::vector<RegisteredMemory> registered(3);
    auto provider = std::make_unique<test::Provider>();
    auto* observed = provider.get();
    std::unique_ptr<kv::KvClient> client = std::make_unique<Instance>(std::move(provider), nullptr);
    if (!client->Init({}).ok()) { return 1; }

    TaskId id = kv::kInvalidTaskId;
    TaskResult result;
    std::vector<TaskResult> results;
    if (!Reached(client->QueryAsync("ns", {}, id), "QueryAsync")) { return 2; }
    if (!Reached(client->LoadAsync("ns", {}, id), "LoadAsync")) { return 3; }
    if (!Reached(client->LoadAsyncWithConsistence("ns", {}, id), "LoadAsyncWithConsistence")) { return 4; }
    if (!Reached(client->StoreAsync("ns", {}, id), "StoreAsync")) { return 5; }
    if (!Reached(client->DeleteAsync("ns", {}, id), "DeleteAsync")) { return 6; }
    if (id != kv::kInvalidTaskId || !client->Check(id)) { return 7; }
    if (!Reached(client->Wait(id, 37, result), "Wait")) { return 8; }
    if (!Reached(client->GetFinished({id}, results), "GetFinished")) { return 9; }

    if (!Reached(client->RegisterRegions(regions, registered), "RegisterRegions") ||
        observed->registeredInput.data != regions.data() || observed->registeredInput.size != regions.size() ||
        observed->registeredOutput != &registered) { return 10; }
    if (!Reached(client->UnregisterRegions(registered), "UnregisterRegions") ||
        observed->unregisteredInput.data != registered.data() ||
        observed->unregisteredInput.size != registered.size()) { return 11; }
    return client->Shutdown().ok() ? 0 : 12;
}
