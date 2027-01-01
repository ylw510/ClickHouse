#include "config.h"

#if USE_OTLP_PROTOBUFS

#include <Server/OTLP/OTLPLogsWriter.h>
#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <opentelemetry/proto/collector/logs/v1/logs_service.pb.h>

#include <limits>
#include <gtest/gtest.h>


namespace DB
{
namespace
{

using opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest;

TEST(OTLPLogsWriter, StructuredValues)
{
    ExportLogsServiceRequest request;
    auto * scope = request.add_resource_logs()->add_scope_logs();
    auto * object = scope->add_log_records()->mutable_body()->mutable_kvlist_value();

    auto * z = object->add_values();
    z->set_key("z");
    auto * array = z->mutable_value()->mutable_array_value();
    array->add_values()->set_bool_value(true);
    array->add_values()->set_int_value(-42);
    array->add_values()->set_string_value("x\ny");
    array->add_values()->set_double_value(1e-7);
    array->add_values();
    auto * a = object->add_values();
    a->set_key("a");
    a->mutable_value()->set_bytes_value("foo!");

    auto * second = scope->add_log_records();
    second->mutable_body()->set_string_value("x\ny");
    second->set_trace_id(String(16, '\0'));
    second->set_span_id("too short");

    const auto block = makeOTLPLogsBlock(request, 2, 4096);
    request.Clear();
    block.checkNumberOfRows();
    ASSERT_EQ(block.rows(), 2u);
    const auto & body = *block.getByName("Body").column;
    EXPECT_EQ(body.getDataAt(0), R"({"a":"Zm9vIQ==","z":[true,-42,"x\ny",1e-7,null]})");
    EXPECT_EQ(body.getDataAt(1), "x\ny");
    EXPECT_TRUE(block.getByName("TraceId").column->getDataAt(1).empty());
    EXPECT_TRUE(block.getByName("SpanId").column->getDataAt(1).empty());
}

TEST(OTLPLogsWriter, ResourceAndScopeBoundaries)
{
    ExportLogsServiceRequest request;
    auto * resource = request.add_resource_logs();
    auto * service = resource->mutable_resource()->add_attributes();
    service->set_key("service.name");
    service->mutable_value()->set_string_value("checkout");
    auto * scope = resource->add_scope_logs();
    scope->mutable_scope()->set_name("cart");
    scope->add_log_records()->set_observed_time_unix_nano(42);
    scope->add_log_records()->set_time_unix_nano(43);
    resource->add_scope_logs()->add_log_records();
    request.add_resource_logs()->add_scope_logs()->add_log_records();

    const auto block = makeOTLPLogsBlock(request, 4, 4096);
    block.checkNumberOfRows();
    ASSERT_EQ(block.rows(), 4u);
    const auto & services = *block.getByName("ServiceName").column;
    const auto & scopes = *block.getByName("ScopeName").column;
    EXPECT_EQ(services.getDataAt(2), "checkout");
    EXPECT_TRUE(services.getDataAt(3).empty());
    EXPECT_EQ(scopes.getDataAt(1), "cart");
    EXPECT_TRUE(scopes.getDataAt(2).empty());
    EXPECT_EQ(block.getByName("Timestamp").column->getInt(0), 42);
}

TEST(OTLPLogsWriter, ExpansionAndRecordLimits)
{
    ExportLogsServiceRequest request;
    auto * resource = request.add_resource_logs();
    auto * attribute = resource->mutable_resource()->add_attributes();
    attribute->set_key("host.name");
    attribute->mutable_value()->set_string_value(String(1024, 'a'));
    auto * scope = resource->add_scope_logs();
    scope->add_log_records();
    EXPECT_EQ(makeOTLPLogsBlock(request, 1, 2048).rows(), 1u);
    scope->add_log_records();
    EXPECT_THROW(makeOTLPLogsBlock(request, 2, 2048), OTLPLogsInputException);
    EXPECT_THROW(makeOTLPLogsBlock(request, 1, 4096), OTLPLogsInputException);
    EXPECT_EQ(makeOTLPLogsBlock(request, 2, 4096).rows(), 2u);
}

TEST(OTLPLogsWriter, RejectInvalidRecords)
{
    ExportLogsServiceRequest request;
    auto * scope = request.add_resource_logs()->add_scope_logs();
    scope->add_log_records();
    auto * record = scope->add_log_records();
    record->set_time_unix_nano(std::numeric_limits<UInt64>::max());
    EXPECT_THROW(makeOTLPLogsBlock(request, 2, 4096), OTLPLogsInputException);
    record->clear_time_unix_nano();
    record->add_attributes()->set_key("duplicate");
    record->add_attributes()->set_key("duplicate");
    EXPECT_THROW(makeOTLPLogsBlock(request, 2, 4096), OTLPLogsInputException);
    record->clear_attributes();
    auto * value = record->mutable_body();
    for (size_t level = 0; level < 33; ++level)
        value = value->mutable_array_value()->add_values();
    EXPECT_THROW(makeOTLPLogsBlock(request, 2, 4096), OTLPLogsInputException);
}

}
}

#endif
