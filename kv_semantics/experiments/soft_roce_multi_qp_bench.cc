// SPDX-License-Identifier: MIT
// A real verbs benchmark for the GroupFence and StagingBuffer lifetime rules.
// It intentionally uses one RC QP so the CQE and buffer ownership effects can
// be isolated from multi-QP scheduling. Run one server and one client locally.

#include <infiniband/verbs.h>

#include <algorithm>
#include <arpa/inet.h>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <iostream>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

#include <netdb.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

namespace {

constexpr std::size_t kPayloadBytes = 4160;
constexpr std::size_t kSignalPeriod = 128;
constexpr std::size_t kStageDepth = 128;
constexpr int kDefaultPort = 18520;
constexpr int kDefaultRxDepth = 512;

enum class Mode { GroupFence, StagingBuffer };

struct Options {
    bool server = false;
    std::string host = "127.0.0.1";
    std::string device = "rxe0";
    int port = kDefaultPort;
    std::size_t groups = 128;
    std::size_t wqesPerGroup = 1024;
    std::size_t qps = 4;
    std::size_t rxDepth = kDefaultRxDepth;
    Mode mode = Mode::GroupFence;
};

struct WireDest {
    std::uint32_t qpn{};
    std::uint32_t psn{};
    std::uint16_t lid{};
    std::uint8_t gid[16]{};
};

struct Resources {
    ibv_device* device{};
    ibv_context* context{};
    ibv_pd* pd{};
    ibv_cq* sendCq{};
    ibv_cq* recvCq{};
    std::vector<ibv_qp*> qps;
    ibv_port_attr port{};
    ibv_gid gid{};
};

struct ClockSample {
    std::uint64_t ns{};
};

std::uint64_t ClockNs(clockid_t id)
{
    timespec ts{};
    if (clock_gettime(id, &ts) != 0) {
        std::perror("clock_gettime");
        std::exit(2);
    }
    return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ULL +
           static_cast<std::uint64_t>(ts.tv_nsec);
}

[[noreturn]] void Fail(const std::string& message)
{
    std::cerr << "ERROR: " << message << "\n";
    std::exit(2);
}

void Check(int rc, const char* operation)
{
    if (rc != 0) {
        Fail(std::string(operation) + ": " + std::strerror(rc));
    }
}

void SendAll(int fd, const void* data, std::size_t bytes)
{
    const auto* cursor = static_cast<const std::uint8_t*>(data);
    while (bytes != 0) {
        const ssize_t sent = send(fd, cursor, bytes, MSG_NOSIGNAL);
        if (sent <= 0) {
            Fail("control send");
        }
        cursor += sent;
        bytes -= static_cast<std::size_t>(sent);
    }
}

void ReceiveAll(int fd, void* data, std::size_t bytes)
{
    auto* cursor = static_cast<std::uint8_t*>(data);
    while (bytes != 0) {
        const ssize_t received = recv(fd, cursor, bytes, MSG_WAITALL);
        if (received <= 0) {
            Fail("control receive");
        }
        cursor += received;
        bytes -= static_cast<std::size_t>(received);
    }
}

int OpenControl(const Options& options)
{
    if (options.server) {
        const int listener = socket(AF_INET, SOCK_STREAM, 0);
        if (listener < 0) { Fail("socket"); }
        int reuse = 1;
        Check(setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)),
              "setsockopt");
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(static_cast<std::uint16_t>(options.port));
        address.sin_addr.s_addr = htonl(INADDR_ANY);
        Check(bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)), "bind");
        Check(listen(listener, 1), "listen");
        const int connection = accept(listener, nullptr, nullptr);
        if (connection < 0) { Fail("accept"); }
        close(listener);
        return connection;
    }

    const int connection = socket(AF_INET, SOCK_STREAM, 0);
    if (connection < 0) { Fail("socket"); }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<std::uint16_t>(options.port));
    if (inet_pton(AF_INET, options.host.c_str(), &address.sin_addr) != 1) {
        Fail("invalid control host");
    }
    if (connect(connection, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
        Fail("connect");
    }
    return connection;
}

Resources OpenResources(const Options& options)
{
    Resources resources{};
    int deviceCount = 0;
    ibv_device** devices = ibv_get_device_list(&deviceCount);
    if (devices == nullptr || deviceCount == 0) {
        Fail("ibv_get_device_list returned no device");
    }
    for (int index = 0; index < deviceCount; ++index) {
        if (options.device == ibv_get_device_name(devices[index])) {
            resources.device = devices[index];
            break;
        }
    }
    if (resources.device == nullptr) {
        ibv_free_device_list(devices);
        Fail("requested device was not found");
    }
    resources.context = ibv_open_device(resources.device);
    ibv_free_device_list(devices);
    if (resources.context == nullptr) { Fail("ibv_open_device"); }
    resources.pd = ibv_alloc_pd(resources.context);
    if (resources.pd == nullptr) { Fail("ibv_alloc_pd"); }
    const int cqDepth = static_cast<int>(std::max<std::size_t>(
        2048, options.wqesPerGroup * options.groups / kSignalPeriod + 64));
    resources.sendCq = ibv_create_cq(resources.context, cqDepth, nullptr, nullptr, 0);
    resources.recvCq = ibv_create_cq(resources.context, static_cast<int>(options.rxDepth + 64),
                                     nullptr, nullptr, 0);
    if (resources.sendCq == nullptr || resources.recvCq == nullptr) {
        Fail("ibv_create_cq");
    }
    ibv_qp_init_attr init{};
    init.send_cq = resources.sendCq;
    init.recv_cq = resources.recvCq;
    init.cap.max_send_wr = 2048;
    init.cap.max_recv_wr = static_cast<std::uint32_t>(options.rxDepth);
    init.cap.max_send_sge = 1;
    init.cap.max_recv_sge = 1;
    init.qp_type = IBV_QPT_RC;
    resources.qps.reserve(options.qps);
    for (std::size_t qid = 0; qid < options.qps; ++qid) {
        ibv_qp* qp = ibv_create_qp(resources.pd, &init);
        if (qp == nullptr) { Fail("ibv_create_qp"); }
        resources.qps.push_back(qp);
    }
    if (ibv_query_port(resources.context, 1, &resources.port) != 0 ||
        ibv_query_gid(resources.context, 1, 0, &resources.gid) != 0) {
        Fail("query port or gid");
    }
    ibv_qp_attr attr{};
    attr.qp_state = IBV_QPS_INIT;
    attr.pkey_index = 0;
    attr.port_num = 1;
    attr.qp_access_flags = 0;
    for (ibv_qp* qp : resources.qps) {
        if (ibv_modify_qp(qp, &attr,
                          IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT |
                              IBV_QP_ACCESS_FLAGS) != 0) {
            Fail("modify QP to INIT");
        }
    }
    return resources;
}

WireDest LocalDest(const Resources& resources, std::size_t qid)
{
    WireDest dest{};
    dest.qpn = resources.qps[qid]->qp_num;
    dest.psn = static_cast<std::uint32_t>(std::rand()) & 0xffffffU;
    dest.lid = resources.port.lid;
    std::memcpy(dest.gid, resources.gid.raw, sizeof(dest.gid));
    return dest;
}

void ConnectQp(Resources& resources, std::size_t qid, const WireDest& local,
               const WireDest& remote)
{
    ibv_qp_attr attr{};
    attr.qp_state = IBV_QPS_RTR;
    attr.path_mtu = IBV_MTU_1024;
    attr.dest_qp_num = remote.qpn;
    attr.rq_psn = remote.psn;
    attr.max_dest_rd_atomic = 1;
    attr.min_rnr_timer = 12;
    attr.ah_attr.is_global = 1;
    attr.ah_attr.dlid = remote.lid;
    attr.ah_attr.sl = 0;
    attr.ah_attr.src_path_bits = 0;
    attr.ah_attr.port_num = 1;
    std::memcpy(attr.ah_attr.grh.dgid.raw, remote.gid, sizeof(remote.gid));
    attr.ah_attr.grh.sgid_index = 0;
    attr.ah_attr.grh.hop_limit = 1;
    if (ibv_modify_qp(resources.qps[qid], &attr,
                      IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU |
                          IBV_QP_DEST_QPN | IBV_QP_RQ_PSN |
                          IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER) != 0) {
        Fail("modify QP to RTR");
    }
    attr.qp_state = IBV_QPS_RTS;
    attr.timeout = 14;
    attr.retry_cnt = 7;
    attr.rnr_retry = 7;
    attr.sq_psn = local.psn;
    attr.max_rd_atomic = 1;
    if (ibv_modify_qp(resources.qps[qid], &attr,
                      IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
                          IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN |
                          IBV_QP_MAX_QP_RD_ATOMIC) != 0) {
        Fail("modify QP to RTS");
    }
}

int Exchange(Resources& resources, const Options& options)
{
    const int socketFd = OpenControl(options);
    std::vector<WireDest> local(options.qps);
    std::vector<WireDest> remote(options.qps);
    for (std::size_t qid = 0; qid < options.qps; ++qid) {
        local[qid] = LocalDest(resources, qid);
    }
    if (options.server) {
        ReceiveAll(socketFd, remote.data(), remote.size() * sizeof(WireDest));
        SendAll(socketFd, local.data(), local.size() * sizeof(WireDest));
    } else {
        SendAll(socketFd, local.data(), local.size() * sizeof(WireDest));
        ReceiveAll(socketFd, remote.data(), remote.size() * sizeof(WireDest));
    }
    for (std::size_t qid = 0; qid < options.qps; ++qid) {
        ConnectQp(resources, qid, local[qid], remote[qid]);
    }
    return socketFd;
}

struct Memory {
    std::vector<std::uint8_t> bytes;
    ibv_mr* mr{};
};

Memory RegisterMemory(Resources& resources, std::size_t bytes)
{
    Memory memory{};
    memory.bytes.resize(bytes);
    memory.mr = ibv_reg_mr(resources.pd, memory.bytes.data(), memory.bytes.size(),
                           IBV_ACCESS_LOCAL_WRITE);
    if (memory.mr == nullptr) { Fail("ibv_reg_mr"); }
    return memory;
}

void PostReceive(Resources& resources, Memory& memory, std::size_t qid, std::size_t slot,
                 std::size_t rxDepth)
{
    ibv_sge sge{};
    const std::size_t offset = (qid * rxDepth + slot) * kPayloadBytes;
    sge.addr = reinterpret_cast<std::uintptr_t>(memory.bytes.data() + offset);
    sge.length = kPayloadBytes;
    sge.lkey = memory.mr->lkey;
    ibv_recv_wr wr{};
    wr.wr_id = (static_cast<std::uint64_t>(qid) << 32) | slot;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    ibv_recv_wr* bad = nullptr;
    if (ibv_post_recv(resources.qps[qid], &wr, &bad) != 0) { Fail("ibv_post_recv"); }
}

std::uint64_t PollSend(Resources& resources, std::size_t expected, std::uint64_t& cqeCount)
{
    std::uint64_t first = 0;
    std::vector<ibv_wc> completions(32);
    std::size_t completed = 0;
    while (completed < expected) {
        const auto remaining = expected - completed;
        const int pollCount = static_cast<int>(std::min<std::size_t>(remaining, completions.size()));
        const int count = ibv_poll_cq(resources.sendCq, pollCount, completions.data());
        if (count < 0) { Fail("ibv_poll_cq send"); }
        if (count == 0) {
            std::this_thread::yield();
            continue;
        }
        if (first == 0) { first = ClockNs(CLOCK_MONOTONIC); }
        for (int index = 0; index < count; ++index) {
            if (completions[index].status != IBV_WC_SUCCESS) {
                Fail("send CQE status is not success");
            }
            ++completed;
            ++cqeCount;
        }
    }
    return first;
}

std::vector<double> SummarizeLatency(const std::vector<std::uint64_t>& values)
{
    std::vector<double> micros;
    micros.reserve(values.size());
    for (std::uint64_t value : values) { micros.push_back(static_cast<double>(value) / 1000.0); }
    std::sort(micros.begin(), micros.end());
    if (micros.empty()) { return {0.0, 0.0}; }
    const auto at = [&](double fraction) {
        const double index = fraction * static_cast<double>(micros.size() - 1);
        const auto low = static_cast<std::size_t>(std::floor(index));
        const auto high = static_cast<std::size_t>(std::ceil(index));
        return micros[low] + (micros[high] - micros[low]) * (index - low);
    };
    return {at(0.50), at(0.99)};
}

void RunServer(Resources& resources, const Options& options, int controlSocket)
{
    Memory receives = RegisterMemory(resources, options.qps * options.rxDepth * kPayloadBytes);
    for (std::size_t qid = 0; qid < options.qps; ++qid) {
        for (std::size_t slot = 0; slot < options.rxDepth; ++slot) {
            PostReceive(resources, receives, qid, slot, options.rxDepth);
        }
    }
    const std::size_t expected = options.groups * options.wqesPerGroup;
    std::size_t completed = 0;
    std::uint64_t cpuStart = ClockNs(CLOCK_PROCESS_CPUTIME_ID);
    const std::uint64_t wallStart = ClockNs(CLOCK_MONOTONIC);
    std::vector<ibv_wc> completions(32);
    while (completed < expected) {
        const int count = ibv_poll_cq(resources.recvCq, static_cast<int>(completions.size()),
                                      completions.data());
        if (count < 0) { Fail("ibv_poll_cq receive"); }
        if (count == 0) {
            std::this_thread::yield();
            continue;
        }
        for (int index = 0; index < count; ++index) {
            if (completions[index].status != IBV_WC_SUCCESS) {
                Fail("receive CQE status is not success");
            }
            const auto qid = static_cast<std::size_t>(completions[index].wr_id >> 32);
            const auto slot = static_cast<std::size_t>(completions[index].wr_id & 0xffffffffU);
            PostReceive(resources, receives, qid, slot, options.rxDepth);
            ++completed;
        }
    }
    const std::uint64_t wallNs = ClockNs(CLOCK_MONOTONIC) - wallStart;
    const std::uint64_t cpuNs = ClockNs(CLOCK_PROCESS_CPUTIME_ID) - cpuStart;
    std::cout << "server mode=" << (options.mode == Mode::GroupFence ? "GroupFence" : "StagingBuffer")
              << " received=" << completed << " elapsed_ms=" << wallNs / 1e6
              << " cpu_percent=" << 100.0 * static_cast<double>(cpuNs) /
                     static_cast<double>(wallNs)
              << "\n";
    close(controlSocket);
    if (ibv_dereg_mr(receives.mr) != 0) { Fail("ibv_dereg_mr receive"); }
}

void RunClient(Resources& resources, const Options& options, int controlSocket)
{
    const std::size_t sourceBytes = options.wqesPerGroup * kPayloadBytes;
    Memory source = RegisterMemory(resources, sourceBytes);
    Memory stagingBuffer = RegisterMemory(resources, options.qps * kStageDepth * kPayloadBytes);
    std::fill(source.bytes.begin(), source.bytes.end(), 0x5a);
    const std::size_t localWqes = options.wqesPerGroup / options.qps;
    std::uint64_t cqeCount = 0;
    std::vector<std::uint64_t> latencies;
    latencies.reserve(options.groups);
    const std::uint64_t cpuStart = ClockNs(CLOCK_PROCESS_CPUTIME_ID);
    const std::uint64_t wallStart = ClockNs(CLOCK_MONOTONIC);
    std::uint64_t sequence = 0;
    // Each QP keeps its own rolling StagingBuffer cursor across group boundaries.
    // CQEs therefore follow the 128-WQE period rather than the group cadence.
    std::vector<std::size_t> qpProgress(options.qps, 0);
    for (std::size_t group = 0; group < options.groups; ++group) {
        const std::uint64_t groupStart = ClockNs(CLOCK_MONOTONIC);
        for (std::size_t qid = 0; qid < options.qps; ++qid) {
            std::size_t local = 0;
            while (local < localWqes) {
                const std::size_t periodOffset = qpProgress[qid] % kSignalPeriod;
                const std::size_t periodRemaining = kSignalPeriod - periodOffset;
                const std::size_t count = std::min(
                    localWqes - local,
                    options.mode == Mode::StagingBuffer ? periodRemaining : kSignalPeriod);
                std::vector<ibv_sge> sges(count);
                std::vector<ibv_send_wr> wrs(count);
                bool signaled = false;
                for (std::size_t index = 0; index < count; ++index) {
                    const std::size_t current = local + index;
                    const std::size_t sourceSlot = qid * localWqes + current;
                    std::uintptr_t address = reinterpret_cast<std::uintptr_t>(
                        source.bytes.data() + sourceSlot * kPayloadBytes);
                    std::uint32_t lkey = source.mr->lkey;
                    if (options.mode == Mode::StagingBuffer) {
                        const std::size_t stageSlot = qpProgress[qid] % kStageDepth;
                        const std::size_t stageOffset = (qid * kStageDepth + stageSlot) * kPayloadBytes;
                        std::memcpy(stagingBuffer.bytes.data() + stageOffset,
                                    source.bytes.data() + sourceSlot * kPayloadBytes, kPayloadBytes);
                        address = reinterpret_cast<std::uintptr_t>(stagingBuffer.bytes.data() + stageOffset);
                        lkey = stagingBuffer.mr->lkey;
                    }
                    sges[index].addr = address;
                    sges[index].length = kPayloadBytes;
                    sges[index].lkey = lkey;
                    wrs[index].wr_id = ++sequence;
                    wrs[index].sg_list = &sges[index];
                    wrs[index].num_sge = 1;
                    wrs[index].opcode = IBV_WR_SEND;
                    const bool groupTail = current + 1 == localWqes;
                    const bool finalTail = group + 1 == options.groups && groupTail;
                    const bool signal = options.mode == Mode::GroupFence
                                             ? groupTail
                                             : ((qpProgress[qid] + 1) % kSignalPeriod == 0 || finalTail);
                    wrs[index].send_flags = (signal && index + 1 == count) ? IBV_SEND_SIGNALED : 0;
                    signaled = signaled || (signal && index + 1 == count);
                    wrs[index].next = index + 1 == count ? nullptr : &wrs[index + 1];
                    ++qpProgress[qid];
                }
                ibv_send_wr* bad = nullptr;
                if (ibv_post_send(resources.qps[qid], &wrs[0], &bad) != 0) {
                    Fail("ibv_post_send");
                }
                local += count;
                if (options.mode == Mode::StagingBuffer && signaled) {
                    PollSend(resources, 1, cqeCount);
                }
            }
        }
        if (options.mode == Mode::GroupFence) {
            PollSend(resources, options.qps, cqeCount);
        }
        latencies.push_back(ClockNs(CLOCK_MONOTONIC) - groupStart);
    }
    const std::uint64_t wallNs = ClockNs(CLOCK_MONOTONIC) - wallStart;
    const std::uint64_t cpuNs = ClockNs(CLOCK_PROCESS_CPUTIME_ID) - cpuStart;
    const auto latency = SummarizeLatency(latencies);
    const std::size_t totalWqes = options.groups * options.wqesPerGroup;
    const std::uint64_t copiedBytes = options.mode == Mode::StagingBuffer ? totalWqes * kPayloadBytes : 0;
    std::cout << "client mode=" << (options.mode == Mode::GroupFence ? "GroupFence" : "StagingBuffer")
              << " qps=" << options.qps << " groups=" << options.groups << " wqes=" << totalWqes
              << " elapsed_ms=" << wallNs / 1e6
              << " throughput_mwqe_s=" << (static_cast<double>(totalWqes) /
                     (static_cast<double>(wallNs) / 1e9) / 1e6)
              << " p50_group_us=" << latency[0] << " p99_group_us=" << latency[1]
              << " cqe_count=" << cqeCount
              << " cpu_percent=" << 100.0 * static_cast<double>(cpuNs) /
                     static_cast<double>(wallNs)
              << " cpu_ns_per_wqe=" << static_cast<double>(cpuNs) /
                     static_cast<double>(totalWqes)
              << " copied_bytes=" << copiedBytes << "\n";
    close(controlSocket);
    if (ibv_dereg_mr(stagingBuffer.mr) != 0 || ibv_dereg_mr(source.mr) != 0) {
        Fail("ibv_dereg_mr send");
    }
}

void Cleanup(Resources& resources)
{
    for (ibv_qp* qp : resources.qps) {
        if (qp) { ibv_destroy_qp(qp); }
    }
    if (resources.sendCq) { ibv_destroy_cq(resources.sendCq); }
    if (resources.recvCq) { ibv_destroy_cq(resources.recvCq); }
    if (resources.pd) { ibv_dealloc_pd(resources.pd); }
    if (resources.context) { ibv_close_device(resources.context); }
}

Options Parse(int argc, char** argv)
{
    Options options{};
    for (int index = 1; index < argc; ++index) {
        const std::string arg = argv[index];
        const auto value = [&](const char* name) {
            if (index + 1 >= argc) { Fail(std::string("missing value for ") + name); }
            return std::string(argv[++index]);
        };
        if (arg == "--server") { options.server = true; }
        else if (arg == "--client") { options.server = false; }
        else if (arg == "--host") { options.host = value("--host"); }
        else if (arg == "--device") { options.device = value("--device"); }
        else if (arg == "--port") { options.port = std::stoi(value("--port")); }
        else if (arg == "--groups") { options.groups = std::stoull(value("--groups")); }
        else if (arg == "--wqes-per-group") { options.wqesPerGroup = std::stoull(value("--wqes-per-group")); }
        else if (arg == "--qps") { options.qps = std::stoull(value("--qps")); }
        else if (arg == "--rx-depth") { options.rxDepth = std::stoull(value("--rx-depth")); }
        else if (arg == "--mode") {
            const auto mode = value("--mode");
            if (mode == "GroupFence") { options.mode = Mode::GroupFence; }
            else if (mode == "StagingBuffer") { options.mode = Mode::StagingBuffer; }
            else { Fail("mode must be GroupFence or StagingBuffer"); }
        } else {
            Fail("unknown argument: " + arg);
        }
    }
    if (options.groups == 0 || options.wqesPerGroup == 0 || options.qps == 0 ||
        options.wqesPerGroup % options.qps != 0 || options.rxDepth < 128) {
        Fail("groups, QPs and WQEs must be positive, WQEs must divide evenly across QPs, "
             "and rx-depth must be at least 128");
    }
    return options;
}

}  // namespace

int main(int argc, char** argv)
{
    const Options options = Parse(argc, argv);
    std::srand(static_cast<unsigned>(getpid()));
    Resources resources = OpenResources(options);
    const int controlSocket = Exchange(resources, options);
    if (options.server) {
        RunServer(resources, options, controlSocket);
    } else {
        RunClient(resources, options, controlSocket);
    }
    Cleanup(resources);
    return 0;
}
