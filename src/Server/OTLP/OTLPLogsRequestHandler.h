#pragma once

#include <Server/HTTP/HTTPRequestHandlerFactory.h>
#include <unordered_map>

namespace Poco::Util { class AbstractConfiguration; }

namespace DB
{

class IServer;

HTTPRequestHandlerFactoryPtr createOTLPLogsHandlerFactory(
    IServer & server,
    const Poco::Util::AbstractConfiguration & config,
    const String & prefix,
    const std::unordered_map<String, String> & common_headers);

}
