#include "kv21/cpu.h"
#include "../lab/provider_test.h"
int main()
{
    kv::v21::VerifyModel<kv::v21::CpuProvider>(kv::v21::Backend::CpuRoce);
    kv::v21::VerifyDrain<kv::v21::CpuProvider>(kv::v21::Backend::CpuRoce,1);
    kv::v21::VerifyDrain<kv::v21::CpuProvider>(kv::v21::Backend::CpuRoce,2);
}
