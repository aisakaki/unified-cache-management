// Allow the instance fixture to own a ViewManager without starting a view refresh.
#include "view/view_manager_impl.h"

namespace kvclient {

ViewManager::ViewManager(LocalViewExchange* exchange)
    : impl_(new ViewManagerImpl{exchange, {}, {}, {}, {}})
{
}
ViewManager::~ViewManager() = default;

}  // namespace kvclient
