# KVClient 模块测试

## 本地盘框桩

默认构建也能运行 `ctest -L '^cpu$' --output-on-failure`。完整的 [runtime_cpu](runtime_cpu.cc)
从 SDK 入口执行，使用与生产库相同的核心目标文件，仅在链接时用
[cpu_appliance.cc](stubs/cpu_appliance.cc) 提供设备入口。桩在 IPv4 回环地址上监听 TCP，复用控制报文编解码。
它在同一进程内独立解析 SEND 的 SQE，按端口、地址、长度和 rkey 校验访问范围，用内存模拟盘端数据，
将响应写回注册区，最后发布 DWORD3。测试无需启动外部服务，桩不会链接进生产库。

第 128 条发送完成时故意扣住盘端回写。此时任务仍在途，注销返回 RESOURCE_BUSY。
释放回写后才能完成任务并注销。另测部分提交、异常 CQE、BUSY、超时、重连、管理 QP、旧 Key 长度拒绝及多节点并发。
真实 libibverbs 构建和实机验收条件见[CPU-RoCE 说明](../README.md#cpu-roce)。

## Soft-RoCE 双进程联调

单机可按[双虚拟机搭建和复跑说明](rxe/README.md)自动启动两端并校验抓包。
下文介绍已有两台隔离测试机时的手工运行方式。

仅在隔离的测试网络上运行。客户端会在 `rxe-test` 命名空间写入和删除固定测试键。
[模拟盘框](rxe_appliance.cc)和[客户端](rxe_client.cc)使用各自进程的 libibverbs 和 RC QP。
生产库和客户端不使用设备桩。盘框复用控制面报文定义，独立解析数据面 SQE，
由盘框接收 SEND、执行 Store 的 RDMA READ 和 Load 的 RDMA WRITE。盘框先回写响应正文，
再单独 WRITE 四字节 DWORD3，客户端按 CID 识别。该发布顺序需要和真实盘框单独核对。

在仓库根目录构建，依赖 Linux、C++17、CMake 和 libibverbs 开发包。
这两个二进制需要显式启动，不加入默认 CTest，也不会自动操作网卡。

```sh
cmake -S kv_semantics/kvclient -B build/kvclient-roce -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_TESTING=ON -DKVCLIENT_ENABLE_CPU_ROCE=ON
cmake --build build/kvclient-roce -j8 --target kvclient_rxe_appliance kvclient_rxe_client
```

准备两台已互通的 Linux 测试机或虚拟机。内核需支持 RXE，用户空间需有
iproute2、ibverbs-utils 和 RXE provider。普通虚拟以太网即可。
用 `ulimit -l` 检查锁页额度，建议两端各至少 16 MiB，以覆盖响应区、发送区和业务 MR。
以下示例使用隔离网卡 eth0，客户端为 192.0.2.10，盘框为 192.0.2.20。
在各自测试机上检查网卡、GID 和链路。仅在没有对应 RXE 设备时创建。

```sh
ip -br addr
sudo modprobe rdma_rxe
sudo modprobe ib_uverbs
sudo rdma link add rxe0 type rxe netdev eth0
rdma link show
ibv_devinfo -d rxe0 -v
```

确认两端均为 ACTIVE，选择与本机 IPv4 对应的 GID 下标，示例为 1。
盘框只接受一次 TCP 建链，测试需允许两端 TCP 18001 和 RoCEv2 UDP 4791 通信。
盘框出现 `READY` 后 60 秒内启动客户端。两端均设置外部超时，避免驱动异常导致进程挂起。

```sh
# 盘框端，等待 READY
timeout -k 5s 180s build/kvclient-roce/kvclient_rxe_appliance 192.0.2.20 18001 rxe0 1
# 客户端，最后一个参数是单条 value 的字节数，缺省 64
timeout -k 5s 180s build/kvclient-roce/kvclient_rxe_client 192.0.2.10 192.0.2.20 18001 1 8195
```

每次运行重新启动盘框。测试用一条 M800 数据 QP，四个低八字节相同的 16B Key，独立的
读写 MR 和 16 字节远端偏移。覆盖部分命中、未命中条目不改写、128 条发送后的 SQ 复用、
删除及注销。成功要求两个进程都以 0 退出，客户端打印 `RXE client PASS`，盘框统计 `commands=136 replies=136`、
`rdma_reads=4 rdma_writes=278`。若使用 8195 字节或 65536 字节，数据还会跨越多个 MTU。
这些计数是操作数，网络包数量会受分段和重传影响。单连接模拟盘框仅供功能验证，不持久化数据。

若本次手动创建了 `rxe0`，测试结束后可在对应测试机执行 `sudo rdma link delete rxe0`。
保留测试前已有的设备。
