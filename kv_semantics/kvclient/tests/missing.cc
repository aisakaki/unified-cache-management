#include "kvclient/transport.h"

// Negative link check. Declarations alone must not supply a working Transport.
int main()
{
    kvclient::Transport transport;
    return static_cast<int>(transport.Stop().code);
}
