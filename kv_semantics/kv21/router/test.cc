// SPDX-License-Identifier: MIT
#include "kv21/router.h"
#include <algorithm>
#include <atomic>
#include <iostream>
#include <thread>

#define REQUIRE(x) do { if (!(x)) { std::cerr << "router:" << __LINE__ << " " #x << '\n'; return 1; } } while (0)

int main()
{
    using namespace kv;
    using namespace kv::v21;
    GlobalView v;
    for (auto id : {10U, 11U, 12U}) { v.nodeViews[id].nodeId = id; }
    v.kvnsViews = {{7, {11, 10, 10}}, {8, {10, 11}}, {9, {12}}, {0, {}}};
    Router::Builder builder;
    std::shared_ptr<const Routes> old, expanded;
    REQUIRE(!builder.Build(v, 0, old).ok() && !old);
    REQUIRE(builder.Build(v, 32, old).ok());
    auto saved = old;
    v.kvnsViews[7].push_back(13);
    REQUIRE(!builder.Build(v, 32, old).ok() && old == saved);
    v.kvnsViews[7].pop_back();

    std::vector<ResolvedKey> keys(257);
    for (unsigned i = 0; i < 256; ++i) { keys[i][15] = static_cast<std::byte>(i); }
    const Range<const ResolvedKey> input{keys.data(), keys.size()};
    std::vector<NodeId> a, b{12345};
    REQUIRE(!old->RouteKeys(7, {nullptr, 1}, b).ok() && b.front() == 12345);
    REQUIRE(!old->RouteKeys(0, input, b).ok() && !old->RouteKeys(99, input, b).ok());
    REQUIRE(old->RouteKeys(9, input, b).ok());
    REQUIRE(std::all_of(b.begin(), b.end(), [](auto i) { return i == 12; }));
    REQUIRE(old->RouteKeys(7, input, a).ok() && a.size() == keys.size());
    REQUIRE(a.front() == a.back());
    REQUIRE(std::count(a.begin(), a.end(), 10) && std::count(a.begin(), a.end(), 11));
    REQUIRE(old->RouteKeys(8, input, b).ok() && a != b);

    v.kvnsViews[7] = {10, 11};
    REQUIRE(builder.Build(v, 32, expanded).ok());
    REQUIRE(expanded->RouteKeys(7, input, b).ok() && b == a);
    v.kvnsViews[7].push_back(12);
    REQUIRE(builder.Build(v, 32, expanded).ok());
    REQUIRE(expanded->RouteKeys(7, input, b).ok() && a != b);
    for (std::size_t i = 0; i < b.size(); ++i) { REQUIRE(a[i] == b[i] || b[i] == 12); }
    std::atomic<bool> stable{true};
    std::vector<std::thread> readers;
    for (int i = 0; i < 4; ++i) {
        readers.emplace_back([&] {
            std::vector<NodeId> local;
            for (int j = 0; j < 100; ++j) {
                if (!old->RouteKeys(7, input, local).ok() || local != a) { stable = false; }
            }
        });
    }
    for (auto& reader : readers) { reader.join(); }
    REQUIRE(stable.load());
    std::cout << "R1 R2 PASS\n";
}
