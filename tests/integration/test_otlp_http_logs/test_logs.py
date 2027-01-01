import gzip
import json

import pytest
import requests

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", main_configs=["configs/http_handlers.xml"])

# ExportLogsServiceRequest encoded with the upstream logs_service.proto.
# Both records share the checkout resource and smoke scope. The second
# record has only an observed timestamp, a structured body and no IDs.
LOGS = bytes.fromhex(
    "0aa9010a1c0a1a0a0c736572766963652e6e616d65120a0a08636865636b6f7574"
    "1288010a0c0a05736d6f6b651203312e30125f0915cdb2c77e68161810091a04"
    "494e464f2a060a0470616964320e0a086f726465722e69641202182a4501010000"
    "4a100123456789abcdef0123456789abcdef52080123456789abcdef5915974d03"
    "7f681618620a6f726465722e7061696412172a0c320a0a080a026f6b12021001"
    "591561e83e7f681618"
)
CONTENT_TYPE = "application/x-protobuf"
AUTH = ("otel_writer", "test-password")


@pytest.fixture(scope="module")
def endpoint():
    try:
        cluster.start()
        node.query(
            """
            CREATE TABLE otel_logs
            (
                Timestamp DateTime64(9, 'UTC'),
                TraceId String,
                SpanId String,
                TraceFlags UInt8,
                SeverityText LowCardinality(String),
                SeverityNumber UInt8,
                ServiceName LowCardinality(String),
                Body String,
                ResourceSchemaUrl LowCardinality(String),
                ResourceAttributes Map(LowCardinality(String), String),
                ScopeSchemaUrl LowCardinality(String),
                ScopeName String,
                ScopeVersion LowCardinality(String),
                ScopeAttributes Map(LowCardinality(String), String),
                LogAttributes Map(LowCardinality(String), String),
                EventName String,
                ServiceCopy String MATERIALIZED ServiceName
            )
            ENGINE = MergeTree ORDER BY (ServiceName, Timestamp)
            """
        )
        node.query("CREATE USER otel_writer IDENTIFIED BY 'test-password'")
        node.query("GRANT INSERT ON default.otel_logs TO otel_writer")
        node.query("CREATE USER otel_reader IDENTIFIED BY 'test-password'")
        yield f"http://{node.ip_address}:8123/v1/logs"
    finally:
        cluster.shutdown()


def post(url, data, auth=AUTH, **headers):
    return requests.post(
        url,
        data=data,
        headers={"Content-Type": CONTENT_TYPE, **headers},
        auth=auth,
        timeout=15,
    )


def assert_success(response):
    assert response.status_code == 200, response.content
    assert response.headers["Content-Type"] == CONTENT_TYPE
    assert response.content == b""


def assert_error(response, status):
    assert response.status_code == status, response.content
    assert response.headers["Content-Type"] == CONTENT_TYPE
    # google.rpc.Status, field 2 (message), with a short UTF-8 diagnostic.
    assert response.content[0] == 0x12
    assert response.content[1] == len(response.content) - 2
    assert response.content[2:].decode()


def test_ingest(endpoint):
    node.query("TRUNCATE TABLE otel_logs")
    assert_success(post(endpoint, b""))
    assert node.query("SELECT count() FROM otel_logs") == "0\n"
    assert_success(post(endpoint, LOGS))
    rows = json.loads(
        node.query(
            """
            SELECT toString(toUnixTimestamp64Nano(Timestamp)) AS ns,
                   ServiceCopy, ScopeName, ScopeVersion, TraceId, SpanId,
                   TraceFlags, SeverityText, SeverityNumber, Body,
                   ResourceAttributes['service.name'], LogAttributes['order.id'], EventName
            FROM otel_logs ORDER BY Timestamp FORMAT JSONCompact
            """
        )
    )["data"]
    assert rows == [
        [
            "1735689600123456789",
            "checkout",
            "smoke",
            "1.0",
            "0123456789abcdef0123456789abcdef",
            "0123456789abcdef",
            1,
            "INFO",
            9,
            "paid",
            "checkout",
            "42",
            "order.paid",
        ],
        [
            "1735689602123456789",
            "checkout",
            "smoke",
            "1.0",
            "",
            "",
            0,
            "",
            0,
            '{"ok":true}',
            "checkout",
            "",
            "",
        ],
    ]


def test_chunked_gzip_and_headers(endpoint):
    node.query("TRUNCATE TABLE otel_logs")
    compressed = gzip.compress(LOGS)
    headers = {
        "X-ClickHouse-User": AUTH[0],
        "X-ClickHouse-Key": AUTH[1],
        "Content-Encoding": "gzip",
    }
    chunks = iter([compressed[:10], compressed[10:]])
    assert_success(post(endpoint, chunks, auth=None, **headers))
    assert node.query("SELECT count() FROM otel_logs") == "2\n"


def test_reject_before_writing(endpoint):
    node.query("TRUNCATE TABLE otel_logs")
    assert_error(post(endpoint, LOGS, auth=None), 401)
    assert_error(post(endpoint, LOGS, auth=(AUTH[0], "incorrect")), 401)
    assert_error(post(endpoint, LOGS, auth=("otel_reader", AUTH[1])), 403)
    assert_error(post(endpoint + "?table=another_table", LOGS), 400)
    assert_error(requests.get(endpoint, timeout=15), 405)
    assert_error(post(endpoint, b"{}", **{"Content-Type": "application/json"}), 415)
    assert_error(post(endpoint, LOGS, **{"Content-Encoding": "zstd"}), 415)
    assert_error(post(endpoint, LOGS[:-1]), 400)
    assert_error(post(endpoint, gzip.compress(LOGS)[:-4], **{"Content-Encoding": "gzip"}), 400)
    # Two records, with the second timestamp outside the DateTime64(9) range.
    assert_error(post(endpoint, LOGS[:-8] + b"\xff" * 8), 400)
    # Concatenating two encodings appends repeated resource_logs fields.
    assert_error(post(endpoint, LOGS * 2), 413)
    assert_error(post(endpoint, LOGS * 3), 413)
    # Empty ResourceLogs bypass the record limit and test the decoded byte limit.
    empty_resources = b"\x0a\x00" * 256
    assert_success(post(endpoint, empty_resources))
    oversized = gzip.compress(empty_resources + b"\x0a\x00")
    assert_error(post(endpoint, oversized, **{"Content-Encoding": "gzip"}), 413)
    assert node.query("SELECT count() FROM otel_logs") == "0\n"
