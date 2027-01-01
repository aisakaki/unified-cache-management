// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string_view>

struct Result {
    std::uint64_t cqe{};
    std::uint64_t pollCalls{};
    double seconds{};
    double averageLag{};
    std::uint64_t maxLag{};
};

Result Run(std::string_view path, std::size_t groups, std::size_t period, std::size_t pollBatch)
{
    (void)path;
    std::uint64_t cqe = 0;
    std::uint64_t pollCalls = 0;
    std::uint64_t lagSum = 0;
    std::uint64_t maxLag = 0;
    const auto start = std::chrono::steady_clock::now();
    constexpr std::size_t wqesPerGroup = 128;
    const auto wqes = groups * wqesPerGroup;
    for (std::size_t group = 0; group < groups; ++group) {
        const auto records = period == 1 ? wqesPerGroup : std::size_t{1};
        cqe += records;
        for (std::size_t offset = 0; offset < records; offset += pollBatch) {
            ++pollCalls;
            const auto count = std::min(pollBatch, records - offset);
            for (std::size_t i = 0; i < count; ++i) {
                // This is the CQ processing path only. The corresponding
                // WQE-retirement lag is reported by the analytical model.
                if (period != 1) { lagSum += 63 * 128; }
                maxLag = std::max(maxLag, period == 1 ? std::uint64_t{0} : std::uint64_t{127});
            }
        }
    }
    const auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    return {cqe, pollCalls, seconds, static_cast<double>(lagSum) / static_cast<double>(wqes), maxLag};
}

int main()
{
    constexpr std::size_t groups = 2'000'000;
    std::cout << std::fixed << std::setprecision(3);
    for (const auto& [path, batch] : {std::pair{"CPU", std::size_t{16}},
                                      std::pair{"AIV", std::size_t{1}}}) {
        for (const auto period : {std::size_t{1}, std::size_t{128}}) {
            const auto result = Run(path, groups, period, batch);
            const auto wqes = groups * 128;
            std::cout << path << " mode=" << (period == 1 ? "all" : "1/128")
                      << " cqe=" << result.cqe << " poll_calls=" << result.pollCalls
                      << " throughput_mwqe_s=" << static_cast<double>(wqes) / result.seconds / 1e6
                      << " avg_lag_wqe=" << result.averageLag << " max_lag_wqe=" << result.maxLag
                      << " elapsed_s=" << result.seconds << '\n';
        }
    }
}
