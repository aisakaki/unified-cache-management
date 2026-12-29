// This executable owns the process and its spdlog pool. Do not shut down a shared pool
// from an individual KVClient instance.
#include "logger.h"
#include <fstream>
#include <unistd.h>

int main()
{
    const auto pid = getpid();
    kv::logger::Setup("kv_log", 3, 5);
    KV_WARN("Node {} has no QP credit", 7);
    kv::logger::Flush();
    spdlog::shutdown();

    std::ifstream file("kv_log/kv-" + std::to_string(pid) + ".log");
    std::string line;
    while (std::getline(file, line)) {
        if (line.find("Node 7 has no QP credit") != std::string::npos &&
            line.find("host_logger_test.cc:") != std::string::npos) {
            return 0;
        }
    }
    return 1;
}
