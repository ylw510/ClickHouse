#include <Processors/Streaming/Aggregation/Window/WindowStates.h>

#include <algorithm>
#include <tuple>
#include <utility>

namespace DB
{

namespace
{

std::pair<std::optional<ClosedWindow>, Int64> tryCloseOldestTumbleWindow(const PaneGrid & grid, Int64 watermark, PaneStates & pane_states)
{
    if (auto closed_pane = pane_states.tryCloseOldestPane(watermark))
        return {ClosedWindow{closed_pane->pane, std::move(closed_pane->chunks)}, nextWindowStart(grid, closed_pane->pane)};

    return {std::nullopt, firstWindowStart(grid, watermark)};
}

std::pair<std::optional<ClosedWindow>, Int64> tryCloseOldestHopWindow(
    const PaneGrid & grid,
    Int64 watermark,
    PaneStates & pane_states,
    ClosedPaneStore & closed_panes,
    Int64 min_window_start)
{
    while (auto closed_pane = pane_states.tryCloseOldestPane(watermark, /*measure_retained_bytes=*/true))
        closed_panes.append(std::move(*closed_pane));

    if (const auto oldest_pane = closed_panes.oldestPaneStart())
    {
        const Int64 window_start = std::max(firstWindowStart(grid, *oldest_pane), min_window_start);
        const Int64 window_end = windowEnd(grid, window_start);
        if (window_end <= watermark)
        {
            ClosedWindow closed_window{window_start, closed_panes.mergeBefore(window_end)};
            const Int64 next_window_start = nextWindowStart(grid, window_start);
            closed_panes.eraseBefore(next_window_start);
            return {std::move(closed_window), next_window_start};
        }
    }

    return {std::nullopt, firstWindowStart(grid, watermark)};
}

}

WindowStates::WindowStates(const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_)
    : params(params_)
    , grid(grid_)
    , pane_states(params_, grid_, keys_counter_)
    , closed_panes(params, keys_counter_)
{
}

void WindowStates::addPaneStates(Int64 pane, const Columns & columns, size_t rows)
{
    const bool is_late = pane < next_window_start;
    if (!is_late)
        pane_states.getOrOpenPane(pane).addStates(columns, rows);
}

std::optional<ClosedWindow> WindowStates::tryCloseOldestWindow(Int64 watermark)
{
    std::optional<ClosedWindow> closed_window;
    if (grid.pane == grid.size)
        std::tie(closed_window, next_window_start) = tryCloseOldestTumbleWindow(grid, watermark, pane_states);
    else
        std::tie(closed_window, next_window_start) = tryCloseOldestHopWindow(grid, watermark, pane_states, closed_panes, next_window_start);

    return closed_window;
}

}
