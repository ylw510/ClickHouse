#include <Processors/Streaming/Aggregation/Window/ClosedPaneStore.h>
#include <Processors/Streaming/Aggregation/StreamingState.h>

#include <Interpreters/TemporaryDataOnDisk.h>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>

#include <utility>

namespace ProfileEvents
{
    extern const Event StreamingAggregationSpillReadBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

ClosedPaneStore::ClosedPaneStore(const StreamingAggregationParams & params_, const KeysCounterPtr & keys_counter_)
    : params(params_)
    , keys_counter(keys_counter_)
    , states_header(params.state->spill_scope ? std::make_shared<const Block>(params.states_header) : nullptr)
{
}

ClosedPaneStore::~ClosedPaneStore()
{
    while (!panes.empty())
        eraseOldest();
}

void ClosedPaneStore::append(ClosedPane pane)
{
    auto & fragment = panes.emplace(pane.pane, Fragment{})->second;
    fragment.chunks = std::move(pane.chunks);
    for (const auto & chunk : fragment.chunks)
        fragment.rows += chunk.getNumRows();

    /// A spill changes the storage of a group, not its lifetime for `max_rows_to_group_by`.
    if (!params.keys.empty())
        keys_counter->incrementAndCheck(fragment.rows);

    if (pane.allocated_bytes == 0)
        return;

    if (params.state->tryReserveClosedBytes(pane.allocated_bytes))
    {
        fragment.resident_bytes = pane.allocated_bytes;
        resident_bytes.fetch_add(pane.allocated_bytes, std::memory_order_relaxed);
    }
    else
        writeFragment(fragment, pane.allocated_bytes);
}

void ClosedPaneStore::writeFragment(Fragment & fragment, size_t bytes)
{
    const auto reserve_size = getTemporaryFileReserveSize(bytes, params.state->min_free_disk_space);
    auto file = std::make_unique<TemporaryBlockStreamHolder>(states_header, params.state->spill_scope, reserve_size);

    /// All chunks of this fragment can share the same arena. Only release them as a
    /// unit, after the complete stream of aggregate states has been finalized.
    for (const auto & chunk : fragment.chunks)
    {
        CurrentThread::checkIfNotCancelled();
        (*file)->write(params.states_header.cloneWithColumns(chunk.getColumns()));
    }
    file->finishWriting();

    fragment.file = std::move(file);
    fragment.chunks = Chunks{};
    if (fragment.resident_bytes)
    {
        resident_bytes.fetch_sub(fragment.resident_bytes, std::memory_order_relaxed);
        params.state->releaseClosedBytes(fragment.resident_bytes);
        fragment.resident_bytes = 0;
    }
}

size_t ClosedPaneStore::spillableBytes() const
{
    return params.state->spill_scope ? resident_bytes.load(std::memory_order_relaxed) : 0;
}

size_t ClosedPaneStore::spill(size_t at_least_bytes)
{
    if (!at_least_bytes || !spillableBytes())
        return 0;

    size_t released = 0;
    for (auto & [_, fragment] : panes)
    {
        if (!fragment.resident_bytes)
            continue;
        const size_t bytes = fragment.resident_bytes;
        writeFragment(fragment, bytes);
        released += bytes;
        if (released >= at_least_bytes)
            break;
    }
    return released;
}

std::optional<Int64> ClosedPaneStore::oldestPaneStart() const
{
    if (panes.empty())
        return std::nullopt;
    return panes.begin()->first;
}

Chunks ClosedPaneStore::mergeBefore(Int64 window_end) const
{
    StatesTable window_table(params, std::make_shared<KeysCounter>(params.max_rows_to_group_by), StreamingStateKind::WindowMerge);
    for (const auto & [pane, fragment] : panes)
    {
        if (pane >= window_end)
            break;

        if (!fragment.file)
        {
            for (const auto & chunk : fragment.chunks)
                window_table.addStates(chunk.getColumns(), chunk.getNumRows());
            continue;
        }

        /// Each overlapping window needs its own reader. Feed the merge one block at
        /// a time, so a read never brings the entire spilled window back into memory.
        auto reader = fragment.file->getReadStream();
        size_t rows = 0;
        while (true)
        {
            CurrentThread::checkIfNotCancelled();
            const auto block = reader->read();
            if (block.empty())
                break;
            rows += block.rows();
            window_table.addStates(block.getColumns(), block.rows());
        }
        if (rows != fragment.rows)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Read {} rows from spilled pane {}, expected {}", rows, pane, fragment.rows);

        ProfileEvents::increment(ProfileEvents::StreamingAggregationSpillReadBytes, fragment.file->getHolder()->getStat().compressed_size);
    }

    return window_table.convertToStatesChunks();
}

void ClosedPaneStore::eraseOldest()
{
    const auto oldest = panes.begin();
    const size_t rows = oldest->second.rows;
    const size_t bytes = oldest->second.resident_bytes;
    panes.erase(oldest);
    if (!params.keys.empty())
        keys_counter->decrement(rows);
    if (bytes)
    {
        resident_bytes.fetch_sub(bytes, std::memory_order_relaxed);
        params.state->releaseClosedBytes(bytes);
    }
}

void ClosedPaneStore::eraseBefore(Int64 window_start)
{
    while (!panes.empty() && panes.begin()->first < window_start)
        eraseOldest();
}

}
