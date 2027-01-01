#include <Processors/Streaming/Aggregation/StreamingState.h>

#include <Interpreters/TemporaryDataOnDisk.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>

#include <utility>

namespace CurrentMetrics
{
    extern const Metric StreamingAggregationOpenPaneBytes;
    extern const Metric StreamingAggregationClosedPaneBytes;
    extern const Metric StreamingAggregationWindowMergeBytes;
    extern const Metric StreamingAggregationGlobalBytes;
    extern const Metric TemporaryFilesForStreamingAggregation;
}

namespace ProfileEvents
{
    extern const Event StreamingAggregationClosedPaneInputBytes;
    extern const Event StreamingAggregationSpillWriteBytes;
    extern const Event StreamingAggregationSpillUncompressedBytes;
    extern const Event StreamingAggregationSpillFiles;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

CurrentMetrics::Metric getStreamingStateMetric(StreamingStateKind kind)
{
    switch (kind)
    {
        case StreamingStateKind::OpenPane: return CurrentMetrics::StreamingAggregationOpenPaneBytes;
        case StreamingStateKind::WindowMerge: return CurrentMetrics::StreamingAggregationWindowMergeBytes;
        case StreamingStateKind::Global: return CurrentMetrics::StreamingAggregationGlobalBytes;
    }
    std::unreachable();
}

StreamingState::StreamingState(UInt64 limit_, UInt64 min_free_disk_space_, const TemporaryDataOnDiskScopePtr & parent)
    : min_free_disk_space(min_free_disk_space_)
    , limit(limit_)
{
    if (!limit)
        return;

    if (!parent || parent->getBackend() == TemporaryDataBackend::None)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Spilling closed panes of a streaming aggregation requires temporary storage");

    spill_scope = parent->childScope({
        .current_metric = CurrentMetrics::TemporaryFilesForStreamingAggregation,
        .bytes_compressed = ProfileEvents::StreamingAggregationSpillWriteBytes,
        .bytes_uncompressed = ProfileEvents::StreamingAggregationSpillUncompressedBytes,
        .num_files = ProfileEvents::StreamingAggregationSpillFiles,
        .spilled_to_disk_operator = "streaming aggregation"});
}

bool StreamingState::tryReserveClosedBytes(size_t bytes)
{
    ProfileEvents::increment(ProfileEvents::StreamingAggregationClosedPaneInputBytes, bytes);

    if (limit)
    {
        auto current = closed_bytes.load(std::memory_order_relaxed);
        do
        {
            if (bytes > limit - current)
                return false;
        }
        while (!closed_bytes.compare_exchange_weak(current, current + bytes, std::memory_order_relaxed));
    }

    CurrentMetrics::add(CurrentMetrics::StreamingAggregationClosedPaneBytes, static_cast<Int64>(bytes));
    return true;
}

void StreamingState::releaseClosedBytes(size_t bytes) noexcept
{
    if (limit)
        closed_bytes.fetch_sub(bytes, std::memory_order_relaxed);

    CurrentMetrics::sub(CurrentMetrics::StreamingAggregationClosedPaneBytes, static_cast<Int64>(bytes));
}

}
