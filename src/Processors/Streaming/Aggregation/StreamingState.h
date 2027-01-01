#pragma once

#include <Common/CurrentMetrics.h>

#include <atomic>
#include <memory>

namespace DB
{

class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;

enum class StreamingStateKind : UInt8
{
    OpenPane,
    WindowMerge,
    Global,
};

CurrentMetrics::Metric getStreamingStateMetric(StreamingStateKind kind);

/// One budget for the closed panes of all output partitions of a window aggregation step.
/// Each processor owns its own fragments. Reserving space never touches another processor's state.
struct StreamingState
{
    StreamingState(UInt64 limit_, UInt64 min_free_disk_space_, const TemporaryDataOnDiskScopePtr & parent);

    /// Returns false if the incoming fragment must go directly to temporary storage.
    bool tryReserveClosedBytes(size_t bytes);
    void releaseClosedBytes(size_t bytes) noexcept;

    const UInt64 min_free_disk_space;
    TemporaryDataOnDiskScopePtr spill_scope;

private:
    const UInt64 limit;
    std::atomic<size_t> closed_bytes{0};
};

using StreamingStatePtr = std::shared_ptr<StreamingState>;

}
