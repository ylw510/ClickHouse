#pragma once

#include <Processors/Streaming/Aggregation/Window/Panes/PaneStates.h>

#include <Common/MapWithMemoryTracking.h>

#include <atomic>
#include <memory>
#include <optional>

namespace DB
{

class TemporaryBlockStreamHolder;

/// Retains the states of a pane until the last `HOP` window which uses it is closed.
/// One owner (`WindowAggregationTransform`) mutates the store. The scheduler can sample its size.
class ClosedPaneStore
{
public:
    ClosedPaneStore(const StreamingAggregationParams & params_, const KeysCounterPtr & keys_counter_);
    ~ClosedPaneStore();

    void append(ClosedPane pane);
    std::optional<Int64> oldestPaneStart() const;
    Chunks mergeBefore(Int64 window_end) const;
    void eraseBefore(Int64 window_start);

    size_t spillableBytes() const;
    size_t spill(size_t at_least_bytes);

private:
    struct Fragment
    {
        Chunks chunks;
        std::unique_ptr<TemporaryBlockStreamHolder> file;
        size_t rows = 0;
        size_t resident_bytes = 0;
    };

    const StreamingAggregationParams & params;
    const KeysCounterPtr keys_counter;
    const std::shared_ptr<const Block> states_header;

    /// A late row can reopen a pane for windows that have not closed yet. Keep its new
    /// fragment after all previous fragments of that pane, regardless of their storage.
    MultiMapWithMemoryTracking<Int64, Fragment> panes;
    std::atomic<size_t> resident_bytes{0};

    void writeFragment(Fragment & fragment, size_t bytes);
    void eraseOldest();
};

}
