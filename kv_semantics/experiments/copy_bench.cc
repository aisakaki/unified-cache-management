// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <vector>

int main()
{
    constexpr std::size_t bytes = 4160;
    constexpr std::size_t rounds = 10000000;
    std::vector<std::byte> source(bytes, std::byte{0x5a});
    std::vector<std::byte> destination(bytes);
    const auto start = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < rounds; ++i) {
        std::memcpy(destination.data(), source.data(), bytes);
        destination[i & (bytes - 1)] = std::byte{static_cast<std::uint8_t>(i)};
    }
    const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    const double total = static_cast<double>(bytes) * rounds;
    std::cout << "bytes=" << total << " elapsed_s=" << elapsed
              << " bandwidth_GBps=" << total / elapsed / 1e9 << '\n';
    return destination[0] == std::byte{0xff};
}
