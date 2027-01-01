#include <Server/OTLP/OTLPLogsRequestHandler.h>

#include "config.h"

#include <Common/Exception.h>

#if USE_OTLP_PROTOBUFS
#include <Common/QueryScope.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <IO/CompressionMethod.h>
#include <IO/HTTPCommon.h>
#include <IO/LimitReadBuffer.h>
#include <IO/Protobuf/ProtobufZeroCopyInputStreamFromReadBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/ZlibInflatingReadBuffer.h>
#include <Interpreters/Context.h>
#include <Interpreters/Session.h>
#include <Parsers/StorageID.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTP/authenticateUserByHTTP.h>
#include <Server/HTTP/deferHTTP100Continue.h>
#include <Server/HTTP/exceptionCodeToHTTPStatus.h>
#include <Server/HTTPHandler.h>
#include <Server/HTTPHandlerFactory.h>
#include <Server/HTTPResponseHeaderWriter.h>
#include <Server/IServer.h>
#include <Server/OTLP/OTLPLogsWriter.h>

#include <Poco/String.h>
#include <google/protobuf/arena.h>
#include <opentelemetry/proto/collector/logs/v1/logs_service.pb.h>

#include <limits>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_DECOMPRESS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LIMIT_EXCEEDED;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUOTA_EXCEEDED;
    extern const int READONLY;
    extern const int SERVER_OVERLOADED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
}

#if USE_OTLP_PROTOBUFS

namespace
{

using LogsRequest = opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest;

struct LogsConfig
{
    StorageID target;
    size_t max_request_bytes;
    size_t max_log_records;
    size_t max_expanded_bytes;
    std::unordered_map<String, String> headers;
};

/// OTLP/HTTP clients decide whether to retry based on the HTTP status. Only send
/// the length-delimited `google.rpc.Status.message` (field 2). The code and details are optional.
void sendError(HTTPServerResponse & response, HTTPResponse::HTTPStatus status, std::string_view message)
{
    /// The client may still be sending its body, especially after an early rejection.
    response.setKeepAlive(false);
    if (status == HTTPResponse::HTTP_UNAUTHORIZED && !response.has("WWW-Authenticate"))
        response.set("WWW-Authenticate", "Basic");
    response.setStatusAndReason(status);
    WriteBufferFromOwnString out;
    writeChar('\x12', out);
    writeStringBinary(message, out);
    const auto & body = out.str();
    response.sendBuffer(body.data(), body.size());
}

void decodeLogs(HTTPServerRequest & request, bool gzip, size_t limit, LogsRequest & logs)
{
    /// The HTTP layer has already bounded the stream by Content-Length or chunked framing.
    /// Enforce both wire and decoded limits, including when no length was advertised.
    LimitReadBuffer::Settings limits{.read_no_more = limit, .expect_eof = true};
    ReadBufferUniquePtr body = std::make_unique<LimitReadBuffer>(wrapReadBufferPointer(request.getStream()), limits);
    if (gzip)
    {
        if (body->eof())
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Empty gzip stream");
        body = std::make_unique<ZlibInflatingReadBuffer>(std::move(body), CompressionMethod::Gzip);
        body = std::make_unique<LimitReadBuffer>(std::move(body), limits);
    }

    /// One Protobuf message per request, with no varint length prefix.
    ProtobufZeroCopyInputStreamFromReadBuffer stream(std::move(body));
    if (!logs.ParseFromZeroCopyStream(&stream))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse OTLP ExportLogsServiceRequest");
}

class OTLPLogsRequestHandler final : public HTTPRequestHandler
{
public:
    OTLPLogsRequestHandler(IServer & server_, std::shared_ptr<const LogsConfig> config_)
        : server(server_), config(std::move(config_))
    {
    }

    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &) override
    {
        applyHTTPResponseHeaders(response, config->headers);
        setResponseDefaultHeaders(response);
        response.setContentType("application/x-protobuf");

        try
        {
            handleLogs(request, response);
        }
        catch (const OTLPLogsInputException & e)
        {
            if (e.code() == ErrorCodes::LIMIT_EXCEEDED)
                return sendError(response, HTTPResponse::HTTP_REQUEST_ENTITY_TOO_LARGE, "OTLP log batch exceeds the configured limits");
            sendError(response, HTTPResponse::HTTP_BAD_REQUEST, "Invalid OTLP log record");
        }
        catch (...)
        {
            if (response.sent())
                throw;

            const int code = getCurrentExceptionCode();
            if (code == ErrorCodes::ACCESS_DENIED || code == ErrorCodes::READONLY)
                return sendError(response, HTTPResponse::HTTP_FORBIDDEN, "Log insertion denied");
            if (code == ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES || code == ErrorCodes::QUOTA_EXCEEDED)
                return sendError(response, HTTPResponse::HTTP_TOO_MANY_REQUESTS, "Log ingestion throttled");
            if (code == ErrorCodes::MEMORY_LIMIT_EXCEEDED || code == ErrorCodes::SERVER_OVERLOADED
                || exceptionCodeToHTTPStatus(code) == HTTPResponse::HTTP_SERVICE_UNAVAILABLE)
                return sendError(response, HTTPResponse::HTTP_SERVICE_UNAVAILABLE, "Log ingestion temporarily unavailable");

            tryLogCurrentException(log, "Failed to insert OTLP logs");
            sendError(response, HTTPResponse::HTTP_INTERNAL_SERVER_ERROR, "Log insertion failed");
        }
    }

private:
    void handleLogs(HTTPServerRequest & request, HTTPServerResponse & response)
    {
        if (request.getMethod() != HTTPRequest::HTTP_POST)
        {
            response.set("Allow", "POST");
            return sendError(response, HTTPResponse::HTTP_METHOD_NOT_ALLOWED, "Expected POST");
        }
        if (request.getURI().contains('?'))
            return sendError(response, HTTPResponse::HTTP_BAD_REQUEST, "Query parameters are not supported");

        auto global_context = server.context();
        Session session(global_context, ClientInfo::Interface::HTTP, request.isSecure());
        /// Require an explicit user even if the SQL endpoint allows anonymous requests.
        HTTPHandlerConnectionConfig connection_config;
        connection_config.default_session_user = "";
        std::unique_ptr<Credentials> credentials;
        HTMLForm params(global_context->getSettingsRef());
        try
        {
            if (!authenticateUserByHTTP(request, params, response, session, credentials, connection_config, global_context, log, /* send_challenge */ false))
                return sendError(response, HTTPResponse::HTTP_UNAUTHORIZED, "Authentication required");
        }
        catch (const Exception & e)
        {
            auto status = exceptionCodeToHTTPStatus(e.code());
            if (status == HTTPResponse::HTTP_UNAUTHORIZED || status == HTTPResponse::HTTP_FORBIDDEN)
                return sendError(response, HTTPResponse::HTTP_UNAUTHORIZED, "Authentication failed");
            if (status == HTTPResponse::HTTP_BAD_REQUEST)
                return sendError(response, status, "Invalid authentication headers");
            throw;
        }

        auto context = session.makeQueryContext(ClientInfo{session.getClientInfo()});
        context->setCurrentQueryId("");
        auto query_scope = QueryScope::create(context);

        if (!isContentType(request, "application/x-protobuf"))
            return sendError(response, HTTPResponse::HTTP_UNSUPPORTED_MEDIA_TYPE, "Expected application/x-protobuf");

        const auto encoding = Poco::toLower(Poco::trim(request.get("Content-Encoding", "")));
        if (!encoding.empty() && encoding != "identity" && encoding != "gzip")
            return sendError(response, HTTPResponse::HTTP_UNSUPPORTED_MEDIA_TYPE, "Unsupported content encoding");
        if (!request.hasContentLength() && !request.getChunkedTransferEncoding())
            return sendError(response, HTTPResponse::HTTP_LENGTH_REQUIRED, "Expected Content-Length or chunked encoding");
        if (request.hasContentLength() && static_cast<UInt64>(request.getContentLength()) > config->max_request_bytes)
            return sendError(response, HTTPResponse::HTTP_REQUEST_ENTITY_TOO_LARGE, "OTLP request too large");

        if (request.getExpectContinue() && shouldDeferHTTP100Continue(request))
            response.sendContinue();

        google::protobuf::Arena arena;
        auto * logs = google::protobuf::Arena::Create<LogsRequest>(&arena);
        try
        {
            decodeLogs(request, encoding == "gzip", config->max_request_bytes, *logs);
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::LIMIT_EXCEEDED)
                return sendError(response, HTTPResponse::HTTP_REQUEST_ENTITY_TOO_LARGE, "OTLP request too large");
            if (e.code() == ErrorCodes::BAD_ARGUMENTS || e.code() == ErrorCodes::CANNOT_DECOMPRESS || e.code() == ErrorCodes::CANNOT_READ_ALL_DATA)
                return sendError(response, HTTPResponse::HTTP_BAD_REQUEST, "Invalid OTLP request body");
            throw;
        }

        writeOTLPLogs(*logs, config->target, context, config->max_log_records, config->max_expanded_bytes);

        /// A successful `ExportLogsServiceResponse` has no fields and encodes to zero bytes.
        response.setStatusAndReason(HTTPResponse::HTTP_OK);
        response.sendBuffer("", 0);
    }

    IServer & server;
    const std::shared_ptr<const LogsConfig> config;
    const LoggerPtr log = getLogger("OTLPLogsRequestHandler");
};

}

HTTPRequestHandlerFactoryPtr createOTLPLogsHandlerFactory(
    IServer & server,
    const Poco::Util::AbstractConfiguration & config,
    const String & prefix,
    const std::unordered_map<String, String> & common_headers)
{
    const auto path = config.getString(prefix + ".url", "");
    if (!path.starts_with('/') || path.contains('?') || path.contains('*'))
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "An OTLP logs rule requires an exact URL path at {}.url", prefix);

    const String handler = prefix + ".handler";
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(handler, keys);
    for (const auto & key : keys)
        if (key != "type" && key != "database" && key != "table" && key != "max_request_bytes" && key != "max_log_records"
            && key != "max_expanded_bytes")
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Unknown OTLP logs option {}.{}", handler, key);

    const auto database = config.getString(handler + ".database", "");
    const auto table = config.getString(handler + ".table", "");
    if (database.empty() || table.empty())
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "OTLP logs require both database and table at {}", handler);

    auto settings = std::make_shared<const LogsConfig>(LogsConfig{
        .target = StorageID(database, table),
        .max_request_bytes = config.getUInt(handler + ".max_request_bytes", 64U << 20),
        .max_log_records = config.getUInt(handler + ".max_log_records", 100000),
        .max_expanded_bytes = config.getUInt(handler + ".max_expanded_bytes", 128U << 20),
        .headers = parseHTTPResponseHeadersWithCommons(config, prefix, common_headers),
    });
    if (!settings->max_request_bytes || settings->max_request_bytes >= std::numeric_limits<Int32>::max()
        || !settings->max_log_records || !settings->max_expanded_bytes)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Invalid OTLP logs size limits at {}", handler);

    auto factory = std::make_shared<HandlingRuleHTTPHandlerFactory<OTLPLogsRequestHandler>>(
        [&server, settings]
        {
            return std::make_unique<OTLPLogsRequestHandler>(server, settings);
        });
    factory->addFiltersFromConfig(config, prefix);
    return factory;
}

#else

HTTPRequestHandlerFactoryPtr createOTLPLogsHandlerFactory(
    IServer &, const Poco::Util::AbstractConfiguration &, const String &, const std::unordered_map<String, String> &)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "ClickHouse was built without OTLP Protobuf support");
}

#endif

}
