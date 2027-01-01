#pragma once

#include "config.h"

#if USE_OTLP_PROTOBUFS

#include <Common/Exception.h>
#include <Interpreters/Context_fwd.h>

namespace opentelemetry::proto::collector::logs::v1
{
class ExportLogsServiceRequest;
}

namespace DB
{

struct StorageID;

/// Only mapping errors should be reported as bad input, even if an INSERT
/// or a dependent materialized view throws an exception with the same code.
class OTLPLogsInputException final : public Exception
{
public:
    using Exception::Exception;
};

Block makeOTLPLogsBlock(
    const opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest & request,
    size_t max_log_records,
    size_t max_expanded_bytes);

void writeOTLPLogs(
    const opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest & request,
    const StorageID & target,
    const ContextMutablePtr & context,
    size_t max_log_records,
    size_t max_expanded_bytes);

}

#endif
