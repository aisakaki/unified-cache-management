// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// ViewManager merges source views and builds routes for each new epoch. It sends the same
// candidate snapshot to ConnectionManager and Transport.

#include "kvclient/view.h"

namespace kvclient {

struct LocalViewExchangeImpl;

// Local clients exchange view data. Routing tables are built within each process.
class LocalViewExchange final {
public:
    // Own the local exchange state independently of the snapshots built from it.
    LocalViewExchange();
    // Release the exchange after local readers and publishers stop.
    ~LocalViewExchange();
    // Make the merged membership and epoch available to local readers on behalf of the master.
    Status Publish(const SharedView&);
    // Read the shared membership and matching epoch into a local copy.
    Status Read(SharedView&);

private:
    std::unique_ptr<LocalViewExchangeImpl> impl_;
};

struct ViewManagerImpl;

// Each KVClient instance has one ViewManager. CM publishes its candidate snapshots.
class ViewManager final {
public:
    // Borrow the local exchange used for shared views.
    explicit ViewManager(LocalViewExchange*);
    // Release the source state after view updates stop.
    ~ViewManager();
    // Configure the static membership or the dynamic sources, role and refresh settings.
    Status Init(const ViewConfig&);
    // Borrow a listener through Stop so that it receives the first and subsequent candidates.
    Status RegisterViewUpdateListener(ViewListener&);
    // After both registrations, deliver the first candidate and start periodic dynamic refresh.
    Status Start();
    // Stop refresh and join the notification thread before releasing borrowed listeners.
    Status Stop();

private:
    std::unique_ptr<ViewManagerImpl> impl_;
};

}  // namespace kvclient
