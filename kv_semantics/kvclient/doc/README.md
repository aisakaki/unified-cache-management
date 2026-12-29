# KVClient contract and link tests

[中文](README.zh-CN.md)

Run the commands below from the repository root on Linux or WSL2. The standalone build needs CMake 3.18+, Ninja and a C++17 compiler. It generates a private 16-byte-key SDK in the build directory. Use that SDK consistently across a test executable.

## Build and run

```bash
src=kv_semantics/kvclient
build=$(mktemp -d)
cmake -S "$src" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build "$build" -j 4
(cd "$build" && ctest --output-on-failure)
```

For a single consumer, use a fresh build directory.

```bash
one=$(mktemp -d)
cmake -S "$src" -B "$one" -G Ninja -DKVCLIENT_MODULE=worker
cmake --build "$one" -j 4
(cd "$one" && ctest -R '^kvclient_worker_link_test$' --output-on-failure)
```

The default CTest suite runs one shared contract test and seven consumer link tests. They exercise the declarations, private member types and test doubles without background loops, hardware or a storage service.

Only the contract test links [test helpers](../tests/stubs/contract_helpers.cc) for group capacity, the last slot, Node admission, timeout boundaries and selection lifetime. These cases check the behavior of the stubs. When a module is ready, remove its stub definitions and link the implementation to run the same cases against it.

| Module selection | Link test | What the fixture controls |
|---|---|---|
| `instance` | [Instance](../tests/instance_link_test.cc) | SDK calls through Instance, Scheduler method names and provider memory descriptor ranges |
| `view` | [View](../tests/view_link_test.cc) | Local view copies, missing membership, independent snapshot routers |
| `connection` | [Connection](../tests/connection_link_test.cc) | Rejection of a directed KeepAlive task at Transport |
| `scheduler` | [Scheduler](../tests/scheduler_link_test.cc) | Latest, explicit and missing epochs, rejected whole-task handoff |
| `worker` | [Worker](../tests/worker_link_test.cc) | FIFO head, stale retirement, unavailable path, submission and flush errors |
| `pipeline` | [SendPipeline](../tests/pipeline_link_test.cc) | QP credit, paired slot pressure, binding failure and retention, Node accounting |
| `completion` | [Completion](../tests/completion_link_test.cc) | Extra Node debit return and delivery of the original child reference |

`transport` includes Worker, SendPipeline and completion. Selecting `common`, `router`, `buffer`, `cpu` or `npu` alone builds header probes only. The full build also compiles [concrete signatures](../tests/contracts.cc) and [SDK calls](../tests/northbound.cc).

## Supply a link stub

1. Keep the consumer on the concrete class. Include its declaration. A forward declaration suffices for a reference, but a call requires the member declaration. Inside Transport, the producer includes `transport/write_rsp_looper.h` to call `Bind`. Keep the looper's implementation header private.
2. Add the required out-of-line definitions to a separate file in [tests/stubs](../tests/stubs). Use the original namespace, overloads, qualifiers and exception specifications. The test translation unit may define its own private implementation, constructor and destructor. Keep that definition out of translation units using the real private implementation. Inline functions run as compiled.
3. List the dependency's file stem in `kvclient_link_test` in [CMakeLists.txt](../CMakeLists.txt). For example, `kvclient_link_test(scheduler connection_manager transport)` builds the scheduler test with the two named stubs. Each executable must have one definition of a given method. Do not link the matching production object or attach stubs to `kvclient_common`.
4. Keep the shell small. Supply just the value needed for the call being checked. The [Worker fixture](../tests/worker_link_test.cc) changes a single flag between calls.

```cpp
const PathRequest request{10, Command::Load, std::nullopt};
SubBatch batch{};
batch.request = request;
SendPipeline::Selection visit;
provider.qpCredit = 3;
if (!port.SelectConnection(request, visit) || port.GetBatchLimit(request, visit) != 3) { return 3; }
provider.submitBusy = true;
if (port.SubmitBatch(batch, {}, visit).code != StatusCode::RESOURCE_BUSY) { return 1; }
provider.submitBusy = false;
if (port.SubmitBatch(batch, {}, visit).code != StatusCode::CONNECTION_ERROR) { return 2; }
```

The flags on the [test provider](../tests/stubs/provider.h) control link stubs only. All 11 provider operations return `UNSUPPORTED`. The [contract test](../tests/contract_test.cc) checks that result through `TransportProvider::Init(limits, options, layout)`. The CM and pipeline tests call the connection, allocation and send boundaries without creating a path, allocating communication memory or sending data.

In the instance, `BufferManager::Init` calls `Malloc` before the provider's single `Init` call. On NPU the runtime and the allocation thread's device context must already be ready. Once the buffers are ready, the instance passes `buffers.Layout()` to `Init`. Stop all buffer users before releasing storage. The provider must still support `Free` after `Shutdown`.

5. Once an implementation is available, add the **consumer's** source to its test target, call its public entry point, and retain stubs only for dependencies. For example, a Worker test can link the real Worker with the SendPipeline stub. A separate SendPipeline test can link the real pipeline with CM and BM stubs. The current link tests exercise these dependency calls directly.

The [Instance test](../tests/instance_link_test.cc) calls the inline forwarding methods through `kv::KvClient`. Task submissions and results go to the [Scheduler stub](../tests/stubs/scheduler.cc). Registration and deregistration go directly to the provider. The test checks the original arrays, counts and output vector. Only the [lifecycle stub](../tests/stubs/instance.cc) supplies the constructor, destructor, `Init` and `Shutdown`. It starts and stops the Scheduler fixture without starting any background threads or performing IO.

## Check the linker

For the default Ninja build, the test object references the method (`U`) and its stub defines it (`T`).

```bash
nm -C "$build/CMakeFiles/kvclient_worker_link_test.dir/tests/worker_link_test.cc.o" | grep 'SendPipeline::SubmitBatch'
nm -C "$build/CMakeFiles/kvclient_stub_send_pipeline.dir/tests/stubs/send_pipeline.cc.o" | grep 'SendPipeline::SubmitBatch'
cmake --build "$build" --target kvclient_missing
```

The last command is a separate negative check. Expect a link error for `Transport::Stop` while Transport has no implementation. An unrelated compiler error does not satisfy this check.

## Use the existing Host logger

The optional standalone target builds the original [logger sources](../../src/common/logger) once, independently of the legacy transport. It needs fmt 11.2.0, spdlog 1.15.3 built with external fmt, zlib 1.3.1 and Threads. Point CMake at the installation prefix of these packages.

```bash
logbuild=$(mktemp -d)
cmake -S "$src" -B "$logbuild" -G Ninja -DKVCLIENT_TEST_HOST_LOGGER=ON -DCMAKE_PREFIX_PATH="$DEPS_PREFIX"
cmake --build "$logbuild" --target kvclient_host_logger_test -j 4
(cd "$logbuild" && ctest -R '^kvclient_host_logger_test$' --output-on-failure)
```

For a standalone Host implementation target, use `target_link_libraries(my_module PRIVATE kvclient_host_logger)` when enabled. The existing full build already compiles these sources in `kv_transport`. Use a single owner in a process. Keep `logger.h` in Host source files, outside public and device headers.

```cpp
#include "logger.h"
// At process startup, before the first log and before starting workers.
kv::logger::Setup("kv_log", 3, 5);  // Directory, rotated files, MiB per file
KV_WARN("Node {} has no QP credit", nodeId);
if (kv::logger::isEnabledFor(kv::logger::Level::DEBUG)) {
    KV_DEBUG("Worker {} selected Node {}", workerId, nodeId);
}
// After log producers stop.
kv::logger::Flush();
```

The logger is process-wide and installs signal handlers. Configure it once. The macros format arguments before rate limiting. Use `KV_LOG_LEVEL=debug` for debugging and `KV_LOG_TO_FILE=0` for console only. `Flush()` queues an asynchronous flush. The [isolated test](../tests/host_logger_test.cc) owns its process and calls `spdlog::shutdown()` before checking the message and source location in the file. An individual client must leave a shared logging pool running.
