#include "kv21/npu.h"
#include "../lab/provider_test.h"
int main()
{
    kv::v21::VerifyModel<kv::v21::NpuProvider>(kv::v21::Backend::NpuRoce);
    kv::v21::VerifyDrain<kv::v21::NpuProvider>(kv::v21::Backend::NpuRoce,1);
    kv::v21::VerifyDrain<kv::v21::NpuProvider>(kv::v21::Backend::NpuRoce,2);
}
