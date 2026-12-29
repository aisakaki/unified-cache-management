# KVClient 契约检查和链接桩测试

[English](README.md)

以下命令在 Linux 或 WSL2 的仓库根目录执行。独立构建需要 CMake 3.18 及以上版本、Ninja 和 C++17 编译器。构建目录会生成独立的 16 字节 Key SDK，同一测试程序的所有源文件都应使用这一份 SDK。

## 编译和运行

```bash
src=kv_semantics/kvclient
build=$(mktemp -d)
cmake -S "$src" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build "$build" -j 4
(cd "$build" && ctest --output-on-failure)
```

单独开发一个模块时，使用独立构建目录。下面只构建 Worker 的检查和测试目标。

```bash
one=$(mktemp -d)
cmake -S "$src" -B "$one" -G Ninja -DKVCLIENT_MODULE=worker
cmake --build "$one" -j 4
(cd "$one" && ctest -R '^kvclient_worker_link_test$' --output-on-failure)
```

默认的 CTest 测试集包含一项公共契约测试和七项调用方链接测试。测试检查真实声明、成员类型及桩的行为，无需后台线程、硬件或盘框服务。

只有公共契约测试会链接[辅助桩函数](../tests/stubs/contract_helpers.cc)，分别覆盖组容量、最后一个槽位、Node 准入、超时边界和选路引用的生命周期。当前这些用例验证的是桩的行为。各模块实现就绪后，移除对应的桩定义，链接真实实现即可复用这些用例。

| 模块选项 | 测试入口 | 验证内容 |
|---|---|---|
| `instance` | [实例](../tests/instance_link_test.cc) | 经 Instance 调用 SDK 接口，检查 Scheduler 的目标方法和 Provider 收到的内存范围 |
| `view` | [视图](../tests/view_link_test.cc) | 本地视图副本、成员缺失、新旧快照的路由表互不影响 |
| `connection` | [连接](../tests/connection_link_test.cc) | Transport 拒收定向 KeepAlive Task |
| `scheduler` | [上层调度](../tests/scheduler_link_test.cc) | 最新、指定和缺失的 epoch，整个 Task 投递被拒 |
| `worker` | [下层调度](../tests/worker_link_test.cc) | 队首读取、队首不匹配时拒绝退队、无路径、提交和封组报错 |
| `pipeline` | [公共下发](../tests/pipeline_link_test.cc) | QP 额度、配对槽不足、绑定失败与引用持有、Node 记账 |
| `completion` | [命令和任务完成](../tests/completion_link_test.cc) | 多还一次 Node 额度、向 Scheduler 交付原来的 SubTask 引用 |

选择 `transport` 会包含 Worker、SendPipeline 和完成模块。单选 `common`、`router`、`buffer`、`cpu`、`npu` 时只有头文件编译检查。完整构建还会编译检查[具体类的签名](../tests/contracts.cc)和[北向 SDK 调用](../tests/northbound.cc)。

## 如何打链接桩

1. 调用方直接依赖具体类。保存引用只需要前置声明，调用方法需要看到该方法的声明。Transport 内部的 SendPipeline 调用 `Bind` 时包含 `transport/write_rsp_looper.h`，无需包含命令完成模块的 Impl。
2. 在 [tests/stubs](../tests/stubs) 单独写一个源文件，按原命名空间、重载、参数、const 和 noexcept 定义用到的方法。桩文件可以单独定义测试用的私有实现、构造和析构。一个程序中不要混用同一类的真实 Impl 和测试 Impl。头文件内联实现仍执行原代码。
3. 在 [CMakeLists.txt](../CMakeLists.txt) 的 `kvclient_link_test` 参数中列出所需桩的文件名，省略扩展名。例如 `kvclient_link_test(scheduler connection_manager transport)` 为 Scheduler 测试链接 CM 和 Transport 两份桩。每个方法只能有一份定义。不要再链接同名真实实现，也不要把桩加入 `kvclient_common`。
4. 桩只提供当前调用需要的最小返回值。例如 [Worker 测试](../tests/worker_link_test.cc)在两次调用之间切换一个标志。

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

[测试 Provider](../tests/stubs/provider.h) 的标志只控制链接桩。Provider 的 11 个操作均返回 `UNSUPPORTED`。[契约测试](../tests/contract_test.cc) 通过 `TransportProvider::Init(limits, options, layout)` 检查该返回值。CM 和 Pipeline 测试调用建链、分配和发送入口，确认调用可达，不实际建立连接、分配通信内存或发送数据。

实例初始化时，`BufferManager::Init` 先调用 Provider 的 `Malloc`。NPU 路径要求此时 Runtime 和申请内存的线程所用的设备上下文已经就绪。缓冲区准备好后，实例将 `buffers.Layout()` 传给 Provider，调用一次 `Init`。销毁时先停止所有缓冲区使用方，再释放内存。Provider 在 `Shutdown` 后仍需支持 `Free`。

5. 业务实现就绪后，在对应测试目标中加入**被测模块自身的源文件**，从其真实入口发起调用，依赖模块继续链接桩。例如 Worker 测试链接真实 Worker 和 SendPipeline 桩，另一个可执行程序链接真实 SendPipeline 和 CM、BM 桩。当前链接测试直接调用依赖接口。

[实例测试](../tests/instance_link_test.cc) 通过 `kv::KvClient` 调用 Instance 的内联转发方法。任务提交与结果查询交给 [Scheduler 桩](../tests/stubs/scheduler.cc)，注册和注销直接交给 Provider。测试核对原始数组、元素数量和注册结果容器。[生命周期桩](../tests/stubs/instance.cc) 提供构造、析构、`Init` 和 `Shutdown`，只负责启停 Scheduler 桩，不启动后台线程或执行真实 IO。

## 核实链接结果

在默认 Ninja 构建中，被测目标文件引用该方法，符号为 `U`。桩目标文件提供定义，符号为 `T`。

```bash
nm -C "$build/CMakeFiles/kvclient_worker_link_test.dir/tests/worker_link_test.cc.o" | grep 'SendPipeline::SubmitBatch'
nm -C "$build/CMakeFiles/kvclient_stub_send_pipeline.dir/tests/stubs/send_pipeline.cc.o" | grep 'SendPipeline::SubmitBatch'
cmake --build "$build" --target kvclient_missing
```

最后一条是单独执行的反向检查。当前 Transport 尚未实现，应在链接时报 `Transport::Stop` 未定义。其他原因导致的编译失败不能算通过。

## 复用原 Host 日志模块

可选的独立构建目标直接编译[原日志源码](../../src/common/logger)，无需引入旧 Transport。依赖版本沿用仓库配置，使用 fmt 11.2.0、启用了外部 fmt 的 spdlog 1.15.3、zlib 1.3.1 和 Threads。将 `DEPS_PREFIX` 指向这些依赖的安装前缀。

```bash
logbuild=$(mktemp -d)
cmake -S "$src" -B "$logbuild" -G Ninja -DKVCLIENT_TEST_HOST_LOGGER=ON -DCMAKE_PREFIX_PATH="$DEPS_PREFIX"
cmake --build "$logbuild" --target kvclient_host_logger_test -j 4
(cd "$logbuild" && ctest -R '^kvclient_host_logger_test$' --output-on-failure)
```

开启后，独立的 Host 实现目标可以使用 `target_link_libraries(my_module PRIVATE kvclient_host_logger)`。原工程已在 `kv_transport` 中编入这份日志源码，集成时只保留一份。仅在 Host 实现文件包含 `logger.h`，避免把日志依赖传入公共头和设备代码。

```cpp
#include "logger.h"
// 由进程入口在首次记录日志和启动线程之前调用。
kv::logger::Setup("kv_log", 3, 5);  // 目录、轮转文件数、每个文件的大小上限（MiB）
KV_WARN("Node {} has no QP credit", nodeId);
if (kv::logger::isEnabledFor(kv::logger::Level::DEBUG)) {
    KV_DEBUG("Worker {} selected Node {}", workerId, nodeId);
}
// 所有日志生产线程停止后调用。
kv::logger::Flush();
```

原 Logger 是进程级单例，首次使用时会注册信号处理器。进程只需配置一次。日志宏在限流前已格式化参数。可设置 `KV_LOG_LEVEL=debug` 调试，设置 `KV_LOG_TO_FILE=0` 仅输出到控制台。`Flush()` 异步请求刷新。[独立测试](../tests/host_logger_test.cc) 独占进程，在检查文件中的消息和源码位置之前调用 `spdlog::shutdown()`。单个 KVClient 实例退出时不能关闭其他实例共用的日志线程池。
