#include <Server/OTLP/OTLPLogsWriter.h>

#if USE_OTLP_PROTOBUFS

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Base64.h>
#include <Common/CurrentThread.h>
#include <Common/Hex.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <opentelemetry/proto/collector/logs/v1/logs_service.pb.h>

#include <charconv>
#include <cmath>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
}

namespace
{

using opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest;
using opentelemetry::proto::common::v1::AnyValue;
using opentelemetry::proto::common::v1::KeyValue;
using KeyValues = google::protobuf::RepeatedPtrField<KeyValue>;

/// Match the `Map` schema of the Collector's ClickHouse exporter, including `EventName`.
const Block & getLogsHeader()
{
    static const Block header = []
    {
        const auto string = make_intrusive<DataTypeString>();
        const auto lc_string = make_intrusive<DataTypeLowCardinality>(string);
        const auto attributes = make_intrusive<DataTypeMap>(lc_string, string);
        const auto uint8 = make_intrusive<DataTypeUInt8>();
        return Block{
            {make_intrusive<DataTypeDateTime64>(9), "Timestamp"},
            {string, "TraceId"},
            {string, "SpanId"},
            {uint8, "TraceFlags"},
            {lc_string, "SeverityText"},
            {uint8, "SeverityNumber"},
            {lc_string, "ServiceName"},
            {string, "Body"},
            {lc_string, "ResourceSchemaUrl"},
            {attributes, "ResourceAttributes"},
            {lc_string, "ScopeSchemaUrl"},
            {string, "ScopeName"},
            {lc_string, "ScopeVersion"},
            {attributes, "ScopeAttributes"},
            {attributes, "LogAttributes"},
            {string, "EventName"}};
    }();
    return header;
}

/// Charge shared attributes once for every record that will contain them.
/// Dividing before multiplication also protects the size computation from overflow.
struct ExpansionBudget
{
    size_t remaining;

    void consume(size_t bytes, size_t copies = 1)
    {
        if (copies && bytes > remaining / copies)
            throw OTLPLogsInputException(ErrorCodes::LIMIT_EXCEEDED, "OTLP logs exceed max_expanded_bytes");
        remaining -= bytes * copies;
    }
};

/// A nested value can grow during JSON escaping. Charge the bytes as we write
/// them, before appending to the string that will be inserted into ClickHouse.
class ValueBuffer final : public WriteBuffer
{
public:
    ValueBuffer(StringWithMemoryTracking & output_, ExpansionBudget & budget_, size_t copies_)
        : WriteBuffer(nullptr, 0), output(output_), budget(budget_), copies(copies_)
    {
        set(buffer_data, sizeof(buffer_data));
    }

private:
    void nextImpl() override
    {
        budget.consume(offset(), copies);
        output.append(buffer_data, offset());
    }

    char buffer_data[512];
    StringWithMemoryTracking & output;
    ExpansionBudget & budget;
    const size_t copies;
};

/// The Collector renders finite floats in decimal in [1e-6, 1e21) and
/// suppresses the leading zero of a two-digit negative exponent.
void writeDouble(double number, WriteBuffer & out, bool nested)
{
    if (!std::isfinite(number))
    {
        if (nested)
            throw OTLPLogsInputException(ErrorCodes::BAD_ARGUMENTS, "Non-finite double in a structured OTLP value");
        writeString(std::isnan(number) ? "NaN" : (number < 0 ? "-Infinity" : "Infinity"), out);
        return;
    }

    const double magnitude = std::abs(number);
    const bool scientific = magnitude != 0 && (magnitude < 1e-6 || magnitude >= 1e21);
    char data[64];
    const auto format = scientific ? std::chars_format::scientific : std::chars_format::fixed;
    auto [end, ec] = std::to_chars(data, data + sizeof(data), number, format);
    if (ec != std::errc{})
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot format a finite OTLP double");
    if (scientific && end - data >= 4 && end[-4] == 'e' && end[-3] == '-' && end[-2] == '0')
    {
        end[-2] = end[-1];
        --end;
    }
    out.write(data, static_cast<size_t>(end - data));
}

template <typename T>
void addUnique(MapWithMemoryTracking<std::string_view, T> & values, std::string_view name, T value)
{
    if (!values.emplace(name, std::move(value)).second)
        throw OTLPLogsInputException(ErrorCodes::BAD_ARGUMENTS, "Duplicate key in OTLP attributes or object");
}

/// Scalar strings are stored verbatim. Objects and arrays use compact JSON,
/// preserving the types of their elements, as in the Collector's `pdata.Value.AsString`.
void writeValue(const AnyValue & value, WriteBuffer & out, size_t depth)
{
    if (depth > 32)
        throw OTLPLogsInputException(ErrorCodes::LIMIT_EXCEEDED, "OTLP value nesting exceeds 32 levels");

    auto write_string = [&](std::string_view text)
    {
        if (depth)
            writeJSONStringWithSlashEscaping(text, out, false);
        else
            writeString(text, out);
    };

    switch (value.value_case())
    {
        case AnyValue::kStringValue:
            write_string(value.string_value());
            break;
        case AnyValue::kBoolValue:
            writeString(value.bool_value() ? "true" : "false", out);
            break;
        case AnyValue::kIntValue:
            writeIntText(value.int_value(), out);
            break;
        case AnyValue::kDoubleValue:
            writeDouble(value.double_value(), out, depth != 0);
            break;
        case AnyValue::kBytesValue:
            write_string(base64Encode(value.bytes_value()));
            break;
        case AnyValue::kArrayValue:
        {
            out.write('[');
            bool first = true;
            for (const auto & element : value.array_value().values())
            {
                if (!first)
                    out.write(',');
                first = false;
                writeValue(element, out, depth + 1);
            }
            out.write(']');
            break;
        }
        case AnyValue::kKvlistValue:
        {
            MapWithMemoryTracking<std::string_view, const AnyValue *> sorted;
            for (const auto & entry : value.kvlist_value().values())
                addUnique(sorted, entry.key(), &entry.value());
            out.write('{');
            bool first = true;
            for (const auto & [key, element] : sorted)
            {
                if (!first)
                    out.write(',');
                first = false;
                writeJSONStringWithSlashEscaping(key, out, false);
                out.write(':');
                writeValue(*element, out, depth + 1);
            }
            out.write('}');
            break;
        }
        case AnyValue::VALUE_NOT_SET:
        case AnyValue::kStringValueStrindex: /// String table references only apply to profiles.
            if (depth)
                writeString("null", out);
            break;
    }
}

StringWithMemoryTracking renderValue(const AnyValue & value, ExpansionBudget & budget, size_t copies)
{
    if (value.has_string_value())
    {
        const auto & text = value.string_value();
        budget.consume(text.size(), copies);
        return StringWithMemoryTracking(text.data(), text.size());
    }

    StringWithMemoryTracking result;
    ValueBuffer out(result, budget, copies);
    writeValue(value, out, 0);
    out.finalize();
    return result;
}

using Attributes = MapWithMemoryTracking<std::string_view, StringWithMemoryTracking>;

Attributes prepareAttributes(const KeyValues & entries, ExpansionBudget & budget, size_t copies)
{
    Attributes attributes;
    for (const auto & entry : entries)
    {
        budget.consume(2 * sizeof(UInt64), copies);
        budget.consume(entry.key().size(), copies);
        addUnique(attributes, entry.key(), renderValue(entry.value(), budget, copies));
    }
    return attributes;
}

void appendAttributes(IColumn & column, const Attributes & attributes)
{
    auto & map = assert_cast<ColumnMap &>(column);
    auto & keys = map.getNestedData().getColumn(0);
    auto & values = map.getNestedData().getColumn(1);
    for (const auto & [key, value] : attributes)
    {
        keys.insertData(key);
        values.insertData(value);
    }
    map.getNestedColumn().getOffsets().push_back(keys.size());
}

String idToHex(std::string_view id, size_t expected_length)
{
    if (id.size() != expected_length || id.find_first_not_of('\0') == std::string_view::npos)
        return {};
    return hexString(id.data(), id.size());
}

size_t countRecords(const ExportLogsServiceRequest & request, size_t max_log_records)
{
    size_t rows = 0;
    for (const auto & resource : request.resource_logs())
    {
        for (const auto & scope : resource.scope_logs())
        {
            const auto count = static_cast<size_t>(scope.log_records_size());
            if (count > max_log_records - rows)
                throw OTLPLogsInputException(ErrorCodes::LIMIT_EXCEEDED, "OTLP logs exceed max_log_records");
            rows += count;
        }
    }
    return rows;
}

Block buildBlock(const ExportLogsServiceRequest & request, size_t rows, size_t max_expanded_bytes)
{
    ExpansionBudget budget{max_expanded_bytes};
    /// The timestamp, two `UInt8` values, ten string offsets and three map offsets.
    budget.consume(sizeof(Int64) + 2 * sizeof(UInt8) + 13 * sizeof(UInt64), rows);

    const auto & header = getLogsHeader();
    auto columns = header.cloneEmptyColumns();
    for (auto & column : columns)
        column->reserve(rows);

    size_t processed = 0;
    for (const auto & resource : request.resource_logs())
    {
        size_t resource_rows = 0;
        for (const auto & scope : resource.scope_logs())
            resource_rows += static_cast<size_t>(scope.log_records_size());
        if (!resource_rows)
            continue;

        budget.consume(resource.schema_url().size(), resource_rows);
        const auto resource_attributes = prepareAttributes(resource.resource().attributes(), budget, resource_rows);
        const auto service = resource_attributes.find("service.name");
        const std::string_view service_name = service == resource_attributes.end() ? std::string_view{""} : std::string_view(service->second);
        budget.consume(service_name.size(), resource_rows);

        for (const auto & scope : resource.scope_logs())
        {
            const auto scope_rows = static_cast<size_t>(scope.log_records_size());
            if (!scope_rows)
                continue;

            const auto & instrumentation = scope.scope();
            budget.consume(scope.schema_url().size(), scope_rows);
            budget.consume(instrumentation.name().size(), scope_rows);
            budget.consume(instrumentation.version().size(), scope_rows);
            const auto scope_attributes = prepareAttributes(instrumentation.attributes(), budget, scope_rows);

            for (const auto & record : scope.log_records())
            {
                if (processed++ % 1024 == 0)
                    CurrentThread::checkIfNotCancelled();

                const UInt64 timestamp = record.time_unix_nano() ? record.time_unix_nano() : record.observed_time_unix_nano();
                if (timestamp > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                    throw OTLPLogsInputException(ErrorCodes::BAD_ARGUMENTS, "OTLP log timestamp does not fit in DateTime64(9)");
                if (record.severity_number() < 0 || record.severity_number() > 24)
                    throw OTLPLogsInputException(ErrorCodes::BAD_ARGUMENTS, "OTLP log severity number is outside [0, 24]");

                const auto trace_id = idToHex(record.trace_id(), 16);
                const auto span_id = idToHex(record.span_id(), 8);
                budget.consume(trace_id.size() + span_id.size());
                budget.consume(record.severity_text().size());
                budget.consume(record.event_name().size());
                const auto body = renderValue(record.body(), budget, 1);
                const auto attributes = prepareAttributes(record.attributes(), budget, 1);

                size_t i = 0;
                assert_cast<ColumnDecimal<DateTime64> &>(*columns[i++]).insertValue(DateTime64(static_cast<Int64>(timestamp)));
                columns[i++]->insertData(trace_id);
                columns[i++]->insertData(span_id);
                assert_cast<ColumnUInt8 &>(*columns[i++]).insertValue(static_cast<UInt8>(record.flags() & 0xff));
                columns[i++]->insertData(record.severity_text());
                assert_cast<ColumnUInt8 &>(*columns[i++]).insertValue(static_cast<UInt8>(record.severity_number()));
                columns[i++]->insertData(service_name);
                columns[i++]->insertData(body);
                columns[i++]->insertData(resource.schema_url());
                appendAttributes(*columns[i++], resource_attributes);
                columns[i++]->insertData(scope.schema_url());
                columns[i++]->insertData(instrumentation.name());
                columns[i++]->insertData(instrumentation.version());
                appendAttributes(*columns[i++], scope_attributes);
                appendAttributes(*columns[i++], attributes);
                columns[i++]->insertData(record.event_name());
            }
        }
    }
    return header.cloneWithColumns(std::move(columns));
}

}

Block makeOTLPLogsBlock(const ExportLogsServiceRequest & request, size_t max_log_records, size_t max_expanded_bytes)
{
    return buildBlock(request, countRecords(request, max_log_records), max_expanded_bytes);
}

void writeOTLPLogs(
    const ExportLogsServiceRequest & request,
    const StorageID & target,
    const ContextMutablePtr & context,
    size_t max_log_records,
    size_t max_expanded_bytes)
{
    /// A request without log records is a successful no-op.
    const size_t rows = countRecords(request, max_log_records);
    if (!rows)
        return;

    auto insert = make_intrusive<ASTInsertQuery>();
    insert->table_id = target;
    insert->format = "Native";
    auto columns = make_intrusive<ASTExpressionList>();
    for (const auto & name : getLogsHeader().getNames())
        columns->children.emplace_back(make_intrusive<ASTIdentifier>(name));
    insert->columns = columns;

    /// The statement is entirely server-owned. Execute under the authenticated
    /// user's context so column grants and the regular `INSERT` checks apply.
    auto [ast, io] = executeQuery(
        insert->formatWithSecretsOneLine(), context, QueryFlags{.parse_server_owned_query_without_limits = true});
    try
    {
        assertBlocksHaveEqualStructure(getLogsHeader(), io.pipeline.getHeader(), "OTLP logs", ErrorCodes::ILLEGAL_COLUMN);
        auto block = buildBlock(request, rows, max_expanded_bytes);
        PushingPipelineExecutor executor(io.pipeline);
        executor.start();
        executor.push(std::move(block));
        executor.finish();
    }
    catch (...)
    {
        io.onException();
        throw;
    }
    finishExecutedQuery(io, {});
}

}

#endif
