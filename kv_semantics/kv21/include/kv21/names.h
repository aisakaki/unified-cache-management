// The exact namespace hash extraction still needs disk-side golden vectors.
#pragma once
#include "kv21/base.h"
#define XXH_INLINE_ALL
#include "../../../src/common/third_party/xxhash/xxhash.h"
#undef XXH_INLINE_ALL
namespace kv::v21 {
inline KvnsId NamespaceId(const std::string& name)
{
    return static_cast<KvnsId>(XXH3_64bits(name.data(), name.size()));
}
}  // namespace kv::v21
