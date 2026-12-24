#include "kv21/npu.h"
#include "../lab/provider_test.h"
int main()
{
    kv::v21::VerifyModel<kv::v21::NpuProvider>(kv::v21::Backend::NpuRoce);
}
