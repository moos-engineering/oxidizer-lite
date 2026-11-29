from copy import deepcopy
from io import BytesIO
import asyncio
import json

import pyarrow as pa
import pytest
import yaml
from starlette.testclient import TestClient

from oxidizer import Formula, RedisConnection, S3Connection
from oxidizer.reagent import DataHandler
from oxidizer.utils.quench import Quench
from oxidizer.utils.topology import Topology


class Redis:
    def __init__(self):
        self.values = {}

    def json(self):
        return self

    def set(self, key, path, value):
        self.values[key] = value

    def get(self, key):
        return self.values.get(key)

    def scan_iter(self, match):
        return [key for key in self.values if key.startswith(match[:-1])]


class S3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, ContentType):
        self.objects[Bucket, Key] = Body

    def get_object(self, Bucket, Key):
        return {"Body": BytesIO(self.objects[Bucket, Key])}

    def list_objects_v2(self, Bucket, Prefix, **kwargs):
        keys = [key for bucket, key in self.objects if bucket == Bucket and key.startswith(Prefix)]
        return {"Contents": [{"Key": key} for key in keys]}


@pytest.fixture(params=["redis", "s3"])
def connection(request):
    if request.param == "redis":
        return RedisConnection(client=Redis())
    return S3Connection(bucket="reports", prefix="prefix", client=S3())


@pytest.fixture
def template():
    return {
        "templateVersion": 1, "name": "sales", "type": "report",
        "report": {"title": "Sales", "data": [{"name": "orders"}, {"name": "customers"}],
                   "layout": {"rows": [{"name": "summary", "widgets": [
                       {"name": "total", "type": "metric", "title": "Total", "span": 6,
                        "sql": "SELECT SUM(amount) AS total FROM orders", "fields": {"value": "total"}},
                       {"name": "regions", "type": "bar", "title": "Regions", "span": 6,
                        "sql": "SELECT c.region, SUM(o.amount) AS revenue FROM orders o "
                               "JOIN customers c ON o.customer_id = c.id GROUP BY c.region ORDER BY c.region",
                        "fields": {"x": "region", "y": "revenue"}},
                   ]}]}},
    }


@pytest.fixture
def payload():
    return {"id": "sales-report", "name": "Sales report", "instance": "store-1",
            "data": {"orders": [{"customer_id": 1, "amount": 4}, {"customer_id": 2, "amount": 8}],
                     "customers": [{"id": 1, "region": "East"}, {"id": 2, "region": "West"}]}}


def test_quench_resolves_connection_documents():
    client = S3()
    store = Quench({"connection": {"type": "s3", "bucket": "reports", "client": client}})
    assert store.connection.client is client
    with pytest.raises(ValueError, match="connection settings must be a mapping"):
        Quench({"connection": None})


def test_template_storage_worker_output_and_retrieval(connection, template, payload, monkeypatch):
    formula = Formula(connection)
    formula.create_formula_report("sales", template)
    assert formula.list_formula_reports() == ["sales"]
    assert formula.load_formula_report("sales") == template

    method = {"method": "report", "connection": "output", "template": "sales",
              "template_document": formula.load_formula_report("sales")}
    handler = DataHandler()
    filenames = [handler.outgoing_data(method, connection, payload) for _ in range(2)]
    assert len(set(filenames)) == 2
    store = Quench(connection)
    assert store.list_reports("sales-report") == sorted(filenames)
    report = store.get_report("sales-report", filenames[0])
    results = [widget["result"] for widget in report["report"]["layout"]["rows"][0]["widgets"]]
    assert results[0]["rows"] == [[12]]
    assert results[1]["rows"] == [["East", 4], ["West", 8]]

    formula.create_formula_connection("output", {"connection": {"type": "s3"}})
    topology = Topology(formula, object())
    monkeypatch.setattr(Quench, "report_connection", staticmethod(lambda _: connection))
    topology.register_api_endpoints()
    client = TestClient(topology.app)
    assert client.get("/api/reports/sales-report?connection=output").json()["reports"] == sorted(filenames)
    assert client.get(f"/api/reports/sales-report/{filenames[0]}?connection=output").json() == report
    assert client.get("/api/reports/sales-report/missing.json?connection=output").status_code == 404
    assert client.post("/api/configs", json={"content": yaml.safe_dump(template)}).status_code == 201
    assert client.get("/api/report-templates").json() == {"templates": ["sales"]}


def test_widget_errors_are_isolated_and_empty_arrow_is_typed(connection, template, payload):
    payload["data"]["customers"] = []
    report = Quench(connection).render(template, payload)
    total, regions = [widget["result"] for widget in report["report"]["layout"]["rows"][0]["widgets"]]
    assert total["rows"] == [[12]]
    assert regions["status"] == "failed"
    assert "Dataset customers could not be registered" in regions["error"]

    payload["data"]["customers"] = pa.table({"id": pa.array([], type=pa.int64()),
                                             "region": pa.array([], type=pa.string())})
    report = Quench(connection).render(template, payload)
    assert report["report"]["layout"]["rows"][0]["widgets"][1]["result"]["rows"] == []


def test_ctes_sparse_records_and_bar_null_warning(connection, template, payload):
    payload["data"]["orders"] = [{"customer_id": 1}, {"customer_id": 2, "amount": 8}]
    template["report"]["layout"]["rows"][0]["widgets"][0]["sql"] = (
        "WITH totals AS (SELECT SUM(amount) AS total FROM orders) SELECT total FROM totals"
    )
    template["report"]["layout"]["rows"][0]["widgets"][1]["sql"] = (
        "SELECT c.region, o.amount AS revenue FROM orders o JOIN customers c ON o.customer_id = c.id"
    )
    report = Quench(connection).render(template, payload)
    total, regions = [widget["result"] for widget in report["report"]["layout"]["rows"][0]["widgets"]]
    assert total["rows"] == [[8]]
    assert regions["rows"] == [["West", 8]]
    assert regions["warnings"] == ["Omitted 1 rows with null mapped values"]


@pytest.mark.parametrize("sql", [
    "SELECT amount AS total FROM orders",
    "SELECT 'invalid' AS total",
    "SELECT amount AS other FROM orders LIMIT 1",
    "SELECT 1 AS total, 2 AS total",
])
def test_metric_result_contract_failures_are_explicit(connection, template, payload, sql):
    template["report"]["layout"]["rows"][0]["widgets"][0]["sql"] = sql
    result = Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"][0]["result"]
    assert result["status"] == "failed"
    assert result["error"]


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM information_schema.tables",
    "SELECT * FROM sqlite_master",
    "SELECT * FROM sqlite_master WHERE EXISTS (WITH sqlite_master AS (SELECT 1) SELECT * FROM sqlite_master)",
    "SELECT 1; SELECT 2",
    "COPY orders TO '/tmp/report-test'",
])
def test_widget_queries_cannot_access_external_or_catalog_data(connection, template, payload, sql):
    template["report"]["layout"]["rows"][0]["widgets"][0]["sql"] = sql
    result = Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"][0]["result"]
    assert result["status"] == "failed"


def test_template_validation_and_missing_payload_are_explicit(connection, template, payload):
    bad = deepcopy(template)
    bad["report"]["layout"]["rows"][0]["widgets"][1]["span"] = 7
    with pytest.raises(ValueError, match="exceed"):
        Quench(connection).render(bad, payload)
    payload["data"].pop("orders")
    with pytest.raises(ValueError, match="declared datasets"):
        Quench(connection).render(template, payload)
    with pytest.raises(ValueError, match="safe identifier"):
        Quench(connection).list_reports("../escape")


def test_s3_listing_reads_all_pages():
    class PagedS3:
        def list_objects_v2(self, Bucket, Prefix, **kwargs):
            if not kwargs:
                return {"Contents": [{"Key": f"{Prefix}one.json"}], "IsTruncated": True,
                        "NextContinuationToken": "next"}
            assert kwargs == {"ContinuationToken": "next"}
            return {"Contents": [{"Key": f"{Prefix}two.json"}], "IsTruncated": False}

    store = Quench(S3Connection(bucket="reports", prefix="prefix", client=PagedS3()))
    assert store.list_reports("report") == ["one.json", "two.json"]


def test_s3_discovers_report_ids_across_pages_without_unrelated_keys():
    class PagedS3:
        def list_objects_v2(self, Bucket, Prefix, **kwargs):
            assert Prefix == "prefix/"
            if not kwargs:
                return {"Contents": [{"Key": "prefix/sales/one.json"}, {"Key": "prefix/readme.txt"}],
                        "IsTruncated": True, "NextContinuationToken": "next"}
            assert kwargs == {"ContinuationToken": "next"}
            return {"Contents": [{"Key": "prefix/sales/two.json"}, {"Key": "prefix/orders/one.json"},
                                 {"Key": "prefix/other/nested/one.json"}], "IsTruncated": False}

    store = Quench(S3Connection(bucket="reports", prefix="prefix", client=PagedS3()))
    assert store.list_report_ids() == ["orders", "sales"]


def test_redis_discovers_report_ids_from_byte_keys():
    class ByteRedis(Redis):
        def scan_iter(self, match):
            return [key.encode() for key in super().scan_iter(match)]

    client = ByteRedis()
    store = Quench(RedisConnection(client=client))
    store.quench.save("sales", "one.json", {"id": "sales"})
    store.quench.save("sales", "two.json", {"id": "sales"})
    store.quench.save("orders", "one.json", {"id": "orders"})
    client.values["oxidizer:rendered_reports:other:not-a-report"] = {}
    assert store.list_report_ids() == ["orders", "sales"]


def test_topology_merges_report_ids_and_instances_across_connections():
    s3, redis = S3(), Redis()
    first = Quench(S3Connection(bucket="reports", prefix="rendered", client=s3))
    second = Quench(RedisConnection(client=redis))
    first.quench.save("shared", "same.json", {"id": "shared", "name": "S3"})
    second.quench.save("shared", "same.json", {"id": "shared", "name": "Redis"})
    second.quench.save("shared", "unique.json", {"id": "shared", "name": "Unique"})
    first.quench.save("only-s3", "one.json", {"id": "only-s3"})

    class FormulaConnections:
        def list_formula_connections(self):
            return ["objects", "cache"]

        def load_formula_connection(self, name):
            return {
                "objects": {"connection": {"type": "s3", "bucket": "reports", "prefix": "rendered", "client": s3}},
                "cache": {"connection": {"type": "redis", "client": redis}},
            }[name]

    topology = Topology(FormulaConnections(), object(), report_connections=["objects", "cache"])
    topology.register_api_endpoints()
    topology.register_mcp_tools()
    client = TestClient(topology.app)
    assert client.get("/api/reports").json() == {"reports": ["only-s3", "shared"]}
    assert client.get("/api/reports/shared").json() == {"reports": [
        {"connection": "cache", "filename": "same.json"},
        {"connection": "objects", "filename": "same.json"},
        {"connection": "cache", "filename": "unique.json"},
    ]}
    assert client.get("/api/reports/shared/unique.json").json()["name"] == "Unique"
    assert client.get("/api/reports/shared/same.json").status_code == 409
    assert client.get("/api/reports/shared/same.json?connection=objects").json()["name"] == "S3"
    assert client.get("/api/reports/shared/same.json?connection=cache").json()["name"] == "Redis"
    assert client.get("/api/reports/shared/missing.json").status_code == 404
    ids = asyncio.run(topology.mcp.call_tool("list_report_ids", {}))
    assert json.loads(ids.content[0].text) == ["only-s3", "shared"]
    instances = asyncio.run(topology.mcp.call_tool("list_report_instances", {"report_id": "shared"}))
    assert json.loads(instances.content[0].text) == client.get("/api/reports/shared").json()["reports"]
    report = asyncio.run(topology.mcp.call_tool("get_discovered_report", {
        "report_id": "shared", "filename": "unique.json",
    }))
    assert json.loads(report.content[0].text)["name"] == "Unique"


def test_empty_and_missing_configured_report_connections():
    class FormulaConnections:
        def list_formula_connections(self):
            return []

    topology = Topology(FormulaConnections(), object())
    topology.register_api_endpoints()
    client = TestClient(topology.app)
    assert client.get("/api/reports").json() == {"reports": []}
    assert client.get("/api/reports/sales").json() == {"reports": []}
    assert client.get("/api/reports/sales/missing.json").status_code == 404

    topology = Topology(FormulaConnections(), object(), report_connections=["missing"])
    topology.register_api_endpoints()
    client = TestClient(topology.app)
    assert client.get("/api/reports").status_code == 503
    assert client.get("/api/reports/sales").status_code == 503
    assert client.get("/api/reports/sales/missing.json").status_code == 503


def test_report_discovery_does_not_hide_connection_failures():
    healthy = S3()
    Quench(S3Connection(bucket="reports", client=healthy)).quench.save(
        "sales", "one.json", {"id": "sales"}
    )

    class FormulaConnections:
        def list_formula_connections(self):
            return ["healthy", "broken"]

        def load_formula_connection(self, name):
            return {"connection": {
                "type": "s3", "bucket": "reports",
                "client": healthy if name == "healthy" else BrokenS3(),
            }}

    class BrokenS3:
        def list_objects_v2(self, **kwargs):
            raise ValueError("private storage details")

    topology = Topology(FormulaConnections(), object(), report_connections=["healthy", "broken"])
    topology.register_api_endpoints()
    client = TestClient(topology.app)
    for path in ["/api/reports", "/api/reports/sales", "/api/reports/sales/one.json"]:
        response = client.get(path)
        assert response.status_code == 503
        assert "private" not in response.text
