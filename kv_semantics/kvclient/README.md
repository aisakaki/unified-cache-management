# KVClient Host 与 CPU-RoCE 实现

本目录从 `kvclient-architecture` 的 16 字节 Key 接口构建独立的 C++17 库。
`kv::CreateKvClient()` 创建一个独立实例。调度、路由、连接管理、组包、流控、响应处理和恢复均运行在本机。
`FakeProvider` 用异步发送线程和内存中的键值表模拟通信、设备执行和存储。实例之间不共享数据，停机后数据丢失。
默认构建使用 FAKE。可选的 `CpuProvider` 使用 Linux libibverbs 和外部盘框，实机联调要求见下文。

## 编译和使用

在仓库根目录运行以下命令。需要 Linux、CMake 3.18 以上、支持 C++17 的 GCC 和 POSIX 线程。

```sh
cmake -S kv_semantics/kvclient -B build/kvclient -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON
cmake --build build/kvclient -j8
ctest --test-dir build/kvclient --output-on-failure
build/kvclient/kvclient_roundtrip kv_semantics/kvclient/examples/host.cfg
```

[示例程序](examples/roundtrip.cc) 通过公开 SDK 完成注册、写入、查询、按查询版本读取、比对、删除和注销。
传入[静态配置](examples/host.cfg)时使用两个节点。不传配置文件时，示例程序为单个本地模拟节点显式配置 `demo`。成功时输出
`round trip OK, value=2026, epoch=0`。

在上层 CMake 中可使用 `add_subdirectory(kv_semantics/kvclient)` 并链接
`kvclient::kvclient`，应用包含 `<kv_client.h>`。设置 `BUILD_TESTING=OFF` 可跳过示例和运行测试。
`KVCLIENT_MODULE` 保留接口分支的单模块编译检查，默认 `all` 会编译完整库。

**SDK 隔离**　构建目录的 `sdk16` 同时提供 `kv_client.h` 和 `kv_types.h`。通过目标继承头文件路径。
不要在同一进程中混用旧 8 字节 SDK 与该库，两套接口有同名的 C++ 类型和符号。旧库继续使用原有的
8 字节 Key 和 XXH64。新库接受原始 16 字节 Key，或用 XXH3-128 编码字符串的身份字段，
按低 64 位、高 64 位的小端顺序存储。Generic、vLLM Ascend 和 SGLang 共用原有的命名空间解析逻辑。

## CPU-RoCE

没有物理 RDMA 设备时，可以按[双虚拟机 Soft-RoCE 联调指南](tests/rxe/README.md)
启动客户端和模拟盘框，自动校验 SDK 结果与 RoCEv2 抓包。

Linux 上安装 rdma-core 的 libibverbs 开发包及对应网卡驱动。编译时显式打开硬件支持。
以下测试不会向真实盘框写入业务数据。

```sh
src=kv_semantics/kvclient
cmake -S "$src" -B build/kvclient-roce -DCMAKE_BUILD_TYPE=Release \
    -DKVCLIENT_ENABLE_CPU_ROCE=ON -DBUILD_TESTING=ON
cmake --build build/kvclient-roce -j8
(cd build/kvclient-roce && ctest -L '^cpu$' --output-on-failure)
```

将[静态配置示例](examples/cpu_roce.cfg)复制到测试目录，按实机修改源 IPv4、GID 表下标、
RoCE 端口、目标 IPv4、TCP 端口和节点 ID。控制连接按源 IP 绑定，由系统分配临时端口。
源 GID 必须与指定 IPv4 对应，并确认选中网卡、端口、GID 类型和盘端网络匹配。
进程需有足够的锁页额度。非 inline 请求在同一端口的保护域内共用发送内存，
按需注册，每块 128 个 4160 字节的发送槽，约 520 KiB。已注册的块保留至停机。
另需计入各端口的响应区、业务 MR 和设备队列。每条连接的数据和管理 QP 总数不超过 32。

**实机冒烟会写入和删除数据。** 仅在隔离的测试盘框及专用 `demo` 命名空间执行
`build/kvclient-roce/kvclient_roundtrip /path/to/test.cfg`，预留测试键 `example-key`。
初始化成功允许部分连接仍在后台恢复。需要核对完成状态、回读内容和删除结果。

### 控制面与 IO

- [建链](src/provider/cpu/connection.cc)使用独立的 TCP 通道。帧头、CRC32C 和变长 QPN 表参考
  `feature_26A_kvclient` 的 `50a8e078`。36 字节能力私区按 develop 的
  [xrt_neg_cap_rsp](../src/trans_provider/aiv/src/protocol/xrt_rdma_neg_msg.h) 解码，
  38 字节扩展保留末尾填充。两者都含 Delete 上限，Key 长度在私区偏移 28。
  只接受明确通告 16 字节 Key 的对端。未沿用早期 36 字节中缺少 Delete 字段的解释。
  控制报文 KATO 保持原 CPU 默认值 0，CM 独立执行已配置的 KeepAlive。
  数据面支持批量 Store、Load、Delete、Exist 和 KeepAlive。现有协议编码器未定义
  `GetCustomInfo` 的 SQE，该内部命令返回 `UNSUPPORTED`。
- [BufferManager](src/buffer/buffer_manager.cc) 在填槽时取得选定 QP 的非零 CID、响应区 rkey
  和各条 IO 对应端口的 rkey，直接将 SQE 写入发送槽。`rflag=1`，回写地址指向配对响应槽内偏移 8 字节的位置。
  [编解码](src/buffer/kv_codec.cc) 复用 [kv_protocol.cc](../src/trans/proto/kv_protocol.cc)，
  使用新库的 16 字节 Key 类型编译。Fake 模拟盘端读取同一份 SQE，保留对全零 Key 的支持。
  真实 CPU 路径沿用协议对全零 Key 的校验。
- SenderLooper 依照 Worker 环的 head 和 tail 消费封组。空闲时按 1 µs 间隔轮询。
  BufferManager 在发送槽元数据中记录报文长度，在响应槽元数据中记录 IO 数量。
  Sender 按发送槽提供的字节范围和 QP 合链，经过发布屏障再提交各条链。
  建链时 CPU Provider 返回对端通告的批量上限和 MTU。SendPipeline 使用 BufferManager
  计算的报文容量、盘端上限和 QP 额度确定本次批量。
  [驱动](src/provider/cpu/verbs_device.cc)通过 `ibv_post_send` 分别提交各 QP 的 `IBV_WR_SEND`，
  超出 SQ 剩余深度时分段。每次调用由驱动完成入队和通知。发送环不再被引用时推进 head。
  设备支持且长度允许时使用 inline，其余命令字节保留至本地 CQE 覆盖对应发送序号或 QP 销毁成功。
  业务 MR 按源端口分别注册，命令使用选中端口的密钥。
- 每个 Worker 对应一个 CQELooper。成功的本地 CQE 只回收 SQ 空间。盘框用 RDMA WRITE
  回写原槽。BufferManager 提供回写检查函数，用原命令的标识核对回包。CPU Provider
  在连接锁内调用该函数，在确认回包或传输失败后释放 MR 引用并发布响应。
  正常扫描、发送错误和排空处理使用同一检查函数，CPU Provider 无需读取盘端报文字段。
  WriteRspLooper 经由 BufferManager 的 `ResponseView::ReadResponse` 解码盘端 CQE，结算命令并归还额度。
  本地组包失败的命令跳过发送，由发送线程在对应槽发布失败，走相同的结算流程。
  CompletionLooper 按 Scheduler 记录回填任务。CQELooper 不轮询盘框业务响应。
- 部分提交时，`bad_wr` 及未入队的后续命令直接产生失败响应，已接受的前缀正常处理。
  普通错误 CQE 只处理对应命令，Flush CQE 或设备异常事件触发 QP 故障处理。
  设备事件保留原始编号（包括 0），本地故障没有设备事件时使用 `UINT32_MAX`。
- QP 进入 Draining 后停止新选路，CPU 将底层 QP 置为 ERR。CQELooper 按序号回收整批 CQE，
  不再向 ERR 状态的 QP 额外发包。尚有 signaled 命令未回收时继续等待，空轮询不能证明排空。
  若只剩无法确认的 unsignaled 尾部、提交范围不明或 CQ 不可用，须等 QP 销毁成功后再收尾。
  完成排空后，CQELooper 处理 Flush 对应的槽，WriteRspLooper 扫描已发送但没有回包的命令。
  已回写的结果保留，其余返回 `CONNECTION_ERROR`。
  未确认的写操作可能已经执行。不要据此直接重放写请求。
  在飞的业务 MR 注销返回 `RESOURCE_BUSY`。若关闭或注销失败，保留相关资源并重试
  `Shutdown()`，不要提前释放应用缓冲区。若驱动永久拒绝销毁，排空或析构可能阻塞。

M900 启用独立管理 QP 后，Connection 总额度只统计 Active 数据 QP 的可用额度。
管理命令单独按管理 QP 的可用额度选路，两类额度互不借用。重连条件见[配置与恢复](#配置与恢复)。

### 需实机确认

1. 对照盘端抓包确认握手、显式 Key 长度、每命令批量、单条 value 的 `bsrMdts`、KATO 和 CID 回绕。
   每个 QP 的 IO 额度由 `qp.max.inflight.io` 统一配置，不从 `ioqDepth` 或 `totalKeyBatch` 推导。
2. 核对响应地址、写入范围和可见顺序。每个 80 字节 WriteRsp 从偏移 8 接收最多 71 字节的有效响应，
   为对齐状态字借用最后一个空闲元数据字节。盘端须在数据和结果位图可见后最后发布 DWORD3 的 CID 和状态，
   此后不再写此槽。Host 的 acquire 读本身无法保证 DMA 顺序。联调时需覆盖跨缓存行的部分命中和混合结果。
3. 用真实 RoCE 端口验证多网卡选路、断链、在飞 WRITE、异常 CQE、销毁后的 DMA 静默和重连。
   做持续压测，记录吞吐、尾延迟、锁页内存和 QP 数。软件盘框桩不能替代以上验收。

## 请求和完成语义

1. 每次启动时，实例按 `provider.type` 选择一个 Provider，依次初始化视图、通信内存和 Provider。
   BufferManager、ConnectionManager 和 Transport 借用同一个 Provider，直到停机释放完资源。
   重新启动时可以更换后端。首个快照发布后启动 Scheduler。
   TaskLooper 取出请求时按 `IoContext.epoch` 取快照。未指定则用最新版本，指定版本不存在则返回
   `NOT_FOUND`。先按 KVNS 选环，再按 16 字节 Key 和 KVNS ID 定位节点，保留输入位置。
2. Scheduler 在分发前调用一次可选的 `prerequisite`。回调失败时不提交 IO，抛异常时任务返回
   `INTERNAL_ERROR`。请勿在回调中等待同一实例的其他待调度任务。每个节点仅由一个 Worker 组包。
   同一节点、操作和命名空间的相邻任务可以共享一条命令。不同 Query 模式可混合组包。
3. Worker 先选连接，申请 Node 额度，再选 QP。选择在等待期间保持有效。命令条数受配置、盘端协商、
   MTU 和 QP 剩余额度约束。分配槽位、绑定结果后按实际 IO 数扣 QP 额度。每条命令用一个 WQE，
   每个 QP 的第 128 条命令标记为 signaled。Worker 在 Node 受限时重扫已有额度的节点，
   重扫无进展时走阻塞申请，仅在阻塞前满足 `R < W` 时提前封组。常规封组条件为组满、
   实例 WQE 耗尽或整轮无 IO 可组包。每个 Worker 额外预留一个发送组，响应组数量为
   发送组总数的 4 倍。发送组可独立复用，响应组等整组结算后归还。
4. WriteRspLooper 将命令响应保存到批次上下文，归还原 QP、实例 WQE、Node 额度并更新响应位图。
   CompletionLooper 遍历 Scheduler 的任务记录，按切片和原下标回填。任务完成后检查
   `TaskResult.status` 和逐条 `entryStatus`。存在单项失败时整体为 `PARTIAL_FAILED`。
5. `Wait` 消费任务 ID，传入 0 使用配置的默认等待时间。`Check` 不消费结果，未知或已消费的 ID 也返回
   true。`GetFinished` 只消费已完成的任务，逐项返回状态。每个任务只能有一个结果消费者。
   已完成的结果保留到调用方取走或实例停机。请及时取走结果，避免持续占用内存。
   停机先拒绝新请求并排空已接收任务，再停线程和释放内存。

**内存生命周期**　注册 HOST 或 HOST_PINNED 区域，传入同实例的句柄和范围内的子区间。
`KVBuffer.offset` 只作用于远端值，读写不同位置的本地内存需修改 `buffer.region.addr`。
缓冲区由调用方持有，异步提交只复制描述符。所有关联 IO 结束前不得注销、释放或复用其内存。
`Wait` 超时会消费 ID，后台 IO 仍可能访问该内存。不能确认完成时，保留内存直至 `Shutdown()` 成功返回。

## 配置与恢复

`KvClientConfig::LoadFromFile` 支持分节的文本配置，也可通过 `attrs` 和 `transportConfigs` 传值。
每个配置对象对应一个实例。`ip.config.path` 相对主配置文件解析。源地址可重复写多条。
静态模式下，按 `[DstConfig]` 分组，在目的地址后用 `kvns = demo, cache` 指定该组节点服务的命名空间。
通过 SDK 配置时，可用 `config.attrs["kvns"]` 指定公共列表，或用 `TransportConfig::attrs["kvns"]` 为单个目的节点指定列表。

静态视图必须包含至少一个 KVNS 的成员列表。若全部省略，加载配置文件或初始化实例时返回 `INVALID_ARGUMENT`。
仅在指定的成员节点上建环。请求的 KVNS 未配置时，任务结果返回 `NOT_FOUND`。
若引擎从 Key 派生命名空间，配置中需列出解析后的名称，例如 `cache_group1`。

| 参数 | 默认值 | 行为 |
| --- | --- | --- |
| `provider.type` | `FAKE` | 可选 CPU-RoCE。未编译驱动或请求 NPU-RoCE 时返回 UNSUPPORTED，不会自动转用 FAKE |
| `io.send.core.num` / `io.prepare.cores.per.send.core` / `io.response.core.num` | 1 / 2 / 1 | 发送线程数、每个发送线程的 Worker 数、回包扫描线程数 |
| `send.core.numa.node` | -1 | 不绑定。指定时在 Linux 进程允许的 CPU 集合与该 NUMA 节点的交集中选核 |
| `batch.io.num` / `sge.group.capacity` | 16 / 1024 | 每条命令的 IO 上限，以及每个发送组和响应组实际分配的槽位数（32 至 1024，越界时初始化失败） |
| `max.inflight.wqe` / `max.inflight.node` | 8192 / 32 | 实例共享。Node 设为 -1 时无限制 |
| `qp.num` / `qp.max.inflight.io` | 8 / 256 | 数据 QP 数和每个 QP 的 IO 额度。M900 可另开 `admin.qp=1` |
| `keepalive.timeout.s` / `keepalive.interval.ms` | 5 / 100 | 超时时长为正且大于间隔才启用。空闲探测不占用 SDK 任务 ID |
| `reconnection.interval.s` | 5,10,30,60 | 连接失败后按序退避，到上限后保持最后一档 |
| `io.send.timeout.ms` | 1000 | 无可用连接的子任务进入错误队列后计时。与 SDK 等待时间、响应断链计时相互独立 |
| `busy.duration.s` | 1 | 设备明确拒绝的 CQE_RESOURCE_BUSY 命令在原命令结算后延迟重发一次 |
| `client.max_inflight_tasks` | 1024 | 保留 SDK 配置值，Scheduler 不据此限制任务数 |
| `wait_timeout_ms` | 100 | Wait 的默认超时时间 |

响应组发出超过 1 秒仍有未完成命令时，扫描线程将原 QP 置为 Draining 并请求 Provider 置错。
进入 Draining 的 QP 立即退出新选路，已选批次仍按实际 IO 数扣额，收到终态响应后归还。
CPU 路径须同时满足 CQ 排空和可用 IO 额度恢复至 `qp.max.inflight.io`，QP 才转为 Failed。

恢复线程每秒检查一次。连接为 Failed 时需要重连。对 Active 连接，Draining 和 Failed 的 QP 均不计入 Active 数量。

- M800 和未启用管理 QP 的 M900 在所有数据 QP 都不再 Active 时重连。
- 启用管理 QP 的 M900 在管理 QP 进入 Draining 或最后一个 Active 数据 QP 进入 Draining 时重连。

判定需要重连后，停止该连接的新选路，等已选路径引用释放、在飞命令结算后再断开并重建整条连接。
仅部分数据 QP 故障时，剩余健康数据 QP 继续服务。额度暂时用尽不会触发重连。

主备配置下，Host 实现只提升同节点、同目的端点的备用源。原主转为备用，恢复后不自动抢回。
流控额度为零不会触发主备切换。此行为只在 Host 模拟环境验证，不能据此认定 330 支持主备切换。

盘端明确拒绝整条命令并返回 `CQE_RESOURCE_BUSY` 时，WriteRspLooper 结算原槽和额度，
将命令交回原 Worker。`SubBatchContext` 持有按命令顺序排列的 `BatchSlice`，
每个 SubTask 只保留批次引用和切片下标。Worker 等待配置的间隔后，按本批切片直接读取
原 Task 的 IO，无需遍历 Scheduler 的记录或锁住各 SubTask。重发在原 Node 重新选路。额度变小时可拆成多条命令，每个 IO 最多重发一次。
重发期间原切片保持未完成，调用方须保留业务内存及其注册。其他命令照常推进，
前置回调只执行一次。再次被拒绝时将错误返回调用方。连接错误、超时或执行结果未知时
不自动重放写请求。Fake 的故障注入、延迟、统计接口均在 [FakeProvider](include/kvclient/fake_provider.h)，
未增加通用 Provider 的方法。

## 动态视图

`view.mode=1` 时，Master 使用配置的多个源。每个 `[Native]` 或 `[CephMonitor]` 段使用唯一的
`view.server.name`。`[CephMonitor]` 是为兼容旧配置保留的段名。M800 通过 DPU 适配器获取视图，
不使用 Ceph 协议。本地联调可设置 `view.file`，文件按下列格式提供某一源的完整快照。

```text
epoch 101
node 7 127.0.0.1 8001
node 8 127.0.0.1 8002
kvns demo 7 8
```

更新时递增源版本并原子替换整个文件。各源按 ID 排序后合成全局版本，节点 ID 按源隔离。
各源独立计时，同一源的候选端点共用超时预算。刷新失败时沿用该源上次成功结果，首次缺源时初始化失败。
CM 按通知顺序后台处理候选视图，从本轮首次提交建链起最多等待 1 秒后发布，其余路径在后台重试。
初始化等待首版发布，后续更新期间仍可读取已发布的版本。默认保存 4 版快照，`snapshot.capacity` 可调整。
从 Query 到 Load 可通过 `TaskResult.epoch` 和 `IoContext.epoch` 复用路由版本。

Master 与 Local-Slaver 使用相同的 `view.exchange.name` 在同一用户的 `/dev/shm` 中交换快照。
Master 与 Remote-Slaver 使用双方可访问的 `view.master.file`，要求共享文件系统支持原子替换。
共享的是视图，不包含 Fake 的数据。部署时为各组选择独立名称，快照文件在退出后保留。
动态模式下，Master 按源类型使用 `DPUViewAdaptor` 或 `ASUViewAdaptor` 读取视图。
当前两个适配器只支持 `view.file`，仅提供盘端 IP 时返回 `UNSUPPORTED`。

## 验证范围

[按模块运行单元测试和链接桩](tests/README.md)。CPU 回归使用生产 Host 模块及 CpuProvider，其余 Host 回归使用 FakeProvider。

| CTest | 内容 |
| --- | --- |
| `kvclient_runtime_cpu` | SDK 到本地盘框桩，覆盖 TCP 协商、读写删查、延迟回写、QP 故障恢复、多节点低额度并发 |
| `kvclient_runtime_control` | 路由、合并、共享、版本淘汰、首次建链、主备切换和断链恢复 |
| `kvclient_runtime_storage` | 内存注册、范围检查、收发组复用、异步错误、设备未执行的 BUSY |
| `kvclient_runtime_transport` | Node 等待和重扫、跨任务合批、命名空间隔离、乱序回填 |
| `kvclient_runtime_sdk` | SDK 生命周期、读写删查、超时、BUSY、KeepAlive、故障、排空与重启 |
| `kvclient_runtime_stress` | 单实例内并发发起多节点请求，覆盖 96 节点、单 Node 额度和单 WQE 额度 |
| `kvclient_roundtrip` | 仅使用公开 SDK 及示例配置的完整读写流程 |
| `kvclient_legacy_key` | 在独立进程验证原 8 字节 SDK 的哈希结果 |

新库对 Exist 固定使用 `SC=1`，返回所有 Key 的命中信息。首次提交和 BUSY 重试采用相同规则。
CompletionLooper 按输入下标回填 `exists`，Scheduler 在任务完成后按各自模式计算 `matchedKeyCount`。
`PREFIX` 从头统计连续命中数，`EXACT` 统计全部命中次数（包括重复 Key），`REVERSED` 从尾统计连续命中数。
未命中或失败都会中断连续计数。三个模式均按原输入顺序保留完整结果。
共享 SDK 头文件中有关 EXACT 和 REVERSED 的限制描述适用于旧库。

`LoadAsyncWithConsistence` 返回 UNSUPPORTED。独立实例暂不支持旧版共享 Provider 和外部布局偏移映射。
[host_wire.h](src/buffer/host_wire.h) 定义本机槽位元数据和回写发布方式。
CPU-RoCE 的适配层和驱动位于 [src/provider/cpu](src/provider/cpu/)。NPU 算子仍为接口和测试桩。
