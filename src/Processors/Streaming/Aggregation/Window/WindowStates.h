#pragma once

#include <Processors/Chunk.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>
#include <Processors/Streaming/Aggregation/Window/ClosedPaneStore.h>
#include <Processors/Streaming/Aggregation/Window/Panes/PaneStates.h>

#include <Core/Streaming/Time/PaneGrid.h>

#include <limits>
#include <optional>

namespace DB
{

struct ClosedWindow
{
    Int64 window_start = 0;
    Chunks chunks;
};

class WindowStates
{
public:
    WindowStates(const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_);

    void addPaneStates(Int64 pane, const Columns & columns, size_t rows);
    std::optional<ClosedWindow> tryCloseOldestWindow(Int64 watermark);

    size_t spillableBytes() const { return closed_panes.spillableBytes(); }
    size_t spill(size_t at_least_bytes) { return closed_panes.spill(at_least_bytes); }

private:
    const StreamingAggregationParams params;
    const PaneGrid grid;

    PaneStates pane_states;
    ClosedPaneStore closed_panes;
    Int64 next_window_start = std::numeric_limits<Int64>::min();
};

}
