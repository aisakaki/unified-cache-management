// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT
#pragma once

// CompletionLooper uses each completed batch slice to restore results to Task input order.

#include "kvclient/tasks.h"

namespace kvclient {

class Scheduler;

struct CompletionLooper {
    Scheduler& scheduler;

    // Call scheduler.GetTasksForCompletion(tasks) each pass. Scheduler copies TaskRefs from
    // records under registryLock, so Tasks remain visible after leaving sendTasks.
    // Scan outside registryLock. Under Task::progressLock, skip reported children and take
    // ready slices in any completion order. Unlock before backfill. Clear tasks after the pass.
    void Run();
    // Use the child's originalIndices to write the slice into its parent's result.
    void Backfill(const SubTaskRef&, const BatchSlice&);
    // After the last IO and slice are accounted for, mark completionReported once under
    // progressLock and release the lock before calling Scheduler::CompleteSubTask.
    void Complete(const SubTaskRef&);
};

}  // namespace kvclient
