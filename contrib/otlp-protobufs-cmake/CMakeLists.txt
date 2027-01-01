option (ENABLE_OTLP_PROTOBUFS "Enable OTLP/HTTP ingestion" ${ENABLE_PROTOBUF})

if (NOT ENABLE_OTLP_PROTOBUFS OR NOT TARGET ch_contrib::protobuf)
    return()
endif()

set (Protobuf_IMPORT_DIRS "${ClickHouse_SOURCE_DIR}/contrib/opentelemetry-proto")
protobuf_generate_cpp(otlp_sources otlp_headers
    "opentelemetry/proto/common/v1/common.proto"
    "opentelemetry/proto/resource/v1/resource.proto"
    "opentelemetry/proto/logs/v1/logs.proto"
    "opentelemetry/proto/collector/logs/v1/logs_service.proto"
)

add_library (_otlp_protobufs ${otlp_sources} ${otlp_headers})
target_include_directories (_otlp_protobufs SYSTEM PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries (_otlp_protobufs PUBLIC ch_contrib::protobuf)
set_target_properties (_otlp_protobufs PROPERTIES CXX_CLANG_TIDY "")
add_library (ch_contrib::otlp_protobufs ALIAS _otlp_protobufs)
