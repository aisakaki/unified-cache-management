#include "kv21/worker.h"

int main()
{
    kv::v21::Worker worker;
    return static_cast<int>(worker.Stop().code);
}
