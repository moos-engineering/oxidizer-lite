from copy import deepcopy
from datetime import datetime, timedelta, timezone
from io import BytesIO
import asyncio
import json
import uuid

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


def test_metric_icon_is_optional_and_preserved_in_stored_report(connection, template, payload):
    metric = template["report"]["layout"]["rows"][0]["widgets"][0]
    store = Quench(connection)
    assert "icon" not in store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][0]
    metric["icon"] = "chart.bar"
    filename = store.generate(template, payload)
    rendered = store.get_report("sales-report", filename)["report"]["layout"]["rows"][0]["widgets"][0]
    assert rendered["icon"] == "chart.bar"
    assert rendered["result"]["rows"] == [[12]]


def test_generated_timestamp_is_utc_and_filename_uses_instance_and_uuid(connection, template, payload):
    store = Quench(connection)
    before = datetime.now(timezone.utc)
    rendered = store.render(template, payload)
    filename = store.generate(template, payload)
    stored = store.get_report("sales-report", filename)
    after = datetime.now(timezone.utc)

    for report in (rendered, stored):
        assert report["generated_at"].endswith("Z")
        generated_at = datetime.fromisoformat(report["generated_at"])
        assert generated_at.utcoffset() == timedelta(0)
        assert before <= generated_at <= after
    prefix = f"{payload['instance']}-"
    assert filename.startswith(prefix) and filename.endswith(".json")
    suffix = filename[len(prefix):-len(".json")]
    assert uuid.UUID(hex=suffix).version == 4
    assert uuid.UUID(hex=suffix).hex == suffix


@pytest.mark.parametrize("icon", [None, "", "   ", 42, [], {}])
def test_metric_icon_must_be_a_nonempty_string(connection, template, payload, icon):
    template["report"]["layout"]["rows"][0]["widgets"][0]["icon"] = icon
    with pytest.raises(ValueError, match="Metric icon must be a non-empty string"):
        Quench(connection).render(template, payload)


def test_icon_is_rejected_for_nonmetric_widgets(connection, template, payload):
    template["report"]["layout"]["rows"][0]["widgets"][1]["icon"] = "chart.bar"
    with pytest.raises(ValueError, match="Only metric widgets support icon"):
        Quench(connection).render(template, payload)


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


def test_line_widget_renders_and_omits_null_points(connection, template, payload):
    payload["data"]["orders"] = [{"customer_id": 1}, {"customer_id": 2, "amount": 8}]
    widget = template["report"]["layout"]["rows"][0]["widgets"][1]
    widget["type"] = "line"
    widget["sql"] = (
        "SELECT c.region, o.amount AS revenue FROM orders o "
        "JOIN customers c ON o.customer_id = c.id ORDER BY c.region"
    )
    store = Quench(connection)
    filename = store.generate(template, payload)
    result = store.get_report("sales-report", filename)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result == {"status": "success", "columns": ["region", "revenue"], "rows": [["West", 8]],
                      "warnings": ["Omitted 1 rows with null mapped values"]}

    widget["sql"] = "SELECT CAST('2026-01-01' AS DATE) AS region, 8 AS revenue"
    result = store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result["rows"] == [["2026-01-01", 8]]


@pytest.mark.parametrize("sql", [
    "SELECT 1 AS region, 2 AS revenue",
    "SELECT 'East' AS region, 'invalid' AS revenue",
    "SELECT 'East' AS region, 2 AS other",
])
def test_line_widget_reports_invalid_result_contract(connection, template, payload, sql):
    widget = template["report"]["layout"]["rows"][0]["widgets"][1]
    widget["type"] = "line"
    widget["sql"] = sql
    result = Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result["status"] == "failed"
    assert result["error"]


def test_table_widget_preserves_all_columns_rows_and_nulls(connection, template, payload):
    widget = template["report"]["layout"]["rows"][0]["widgets"][1]
    widget.update(type="table", sql="SELECT customer_id, amount, CAST('2026-01-01' AS DATE) AS day "
                                  "FROM orders ORDER BY customer_id")
    widget.pop("fields")
    payload["data"]["orders"][0].pop("amount")
    store = Quench(connection)
    filename = store.generate(template, payload)
    result = store.get_report("sales-report", filename)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result == {"status": "success", "columns": ["customer_id", "amount", "day"],
                      "rows": [[1, None, "2026-01-01"], [2, 8, "2026-01-01"]], "warnings": []}

    widget["sql"] = "SELECT customer_id, amount FROM orders WHERE false"
    result = store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result == {"status": "success", "columns": ["customer_id", "amount"], "rows": [], "warnings": []}

    widget["sql"] = "SELECT 1 AS item, 2 AS item"
    result = store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result["status"] == "failed"
    assert "unique" in result["error"]


@pytest.mark.parametrize("extra", [{"fields": {}}, {"format": {"style": "integer"}}])
def test_table_widget_rejects_fields_and_format(connection, template, payload, extra):
    widget = template["report"]["layout"]["rows"][0]["widgets"][1]
    widget.update(type="table")
    widget.pop("fields")
    widget.update(extra)
    with pytest.raises(ValueError, match="Table widgets do not support fields or format"):
        Quench(connection).render(template, payload)


@pytest.mark.parametrize("kind", ["pie", "donut"])
def test_pie_and_donut_render_nonnegative_values_and_omit_nulls(connection, template, payload, kind):
    widget = template["report"]["layout"]["rows"][0]["widgets"][1]
    widget.update(type=kind, fields={"category": "region", "value": "revenue"}, sql=(
        "SELECT 'East' AS region, 4 AS revenue UNION ALL SELECT 'West', 0 "
        "UNION ALL SELECT NULL, 2 UNION ALL SELECT 'North', NULL"
    ))
    store = Quench(connection)
    filename = store.generate(template, payload)
    result = store.get_report("sales-report", filename)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result == {"status": "success", "columns": ["region", "revenue"],
                      "rows": [["East", 4], ["West", 0]],
                      "warnings": ["Omitted 2 rows with null mapped values"]}

    widget["sql"] = "SELECT CAST('East' AS VARCHAR) AS region, 0 AS revenue WHERE false"
    result = store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result == {"status": "success", "columns": ["region", "revenue"], "rows": [], "warnings": []}

    widget["sql"] = "SELECT 'East' AS region, 0 AS revenue"
    result = store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result["rows"] == [["East", 0]]


@pytest.mark.parametrize("kind", ["pie", "donut"])
@pytest.mark.parametrize("sql,error", [
    ("SELECT 'East' AS region, -1 AS revenue", "non-negative"),
    ("SELECT CAST(NULL AS VARCHAR) AS region, -1 AS revenue", "non-negative"),
    ("SELECT 1 AS region, 2 AS revenue", "category column must be text"),
    ("SELECT 'East' AS region, 'invalid' AS revenue", "numeric"),
    ("SELECT 'East' AS region, CAST('NaN' AS DOUBLE) AS revenue", "finite"),
    ("SELECT 'East' AS region, 2 AS missing", "missing a mapped column"),
])
def test_pie_and_donut_invalid_results_fail_only_the_widget(connection, template, payload, kind, sql, error):
    widget = template["report"]["layout"]["rows"][0]["widgets"][1]
    widget.update(type=kind, fields={"category": "region", "value": "revenue"}, sql=sql)
    results = [item["result"] for item in Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"]]
    assert results[0]["status"] == "success"
    assert results[1]["status"] == "failed"
    assert error in results[1]["error"]


def test_scatter_numeric_and_temporal_axes_with_optional_category(connection, template, payload):
    widget = template["report"]["layout"]["rows"][0]["widgets"][1]
    widget.update(type="scatter", fields={"x": "customer_id", "y": "amount"},
                  sql="SELECT customer_id, amount FROM orders ORDER BY customer_id")
    store = Quench(connection)
    result = store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result == {"status": "success", "columns": ["customer_id", "amount"],
                      "rows": [[1, 4], [2, 8]], "warnings": []}

    widget["fields"]["category"] = "region"
    widget["sql"] = (
        "SELECT CAST('2026-01-01' AS DATE) AS customer_id, o.amount, c.region "
        "FROM orders o JOIN customers c ON o.customer_id = c.id ORDER BY c.region"
    )
    payload["data"]["customers"][0]["region"] = None
    filename = store.generate(template, payload)
    result = store.get_report("sales-report", filename)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result == {"status": "success", "columns": ["customer_id", "amount", "region"],
                      "rows": [["2026-01-01", 8, "West"]],
                      "warnings": ["Omitted 1 rows with null mapped values"]}

    widget["sql"] = (
        "SELECT CAST(NULL AS DATE) AS customer_id, 8 AS amount, 'East' AS region "
        "UNION ALL SELECT DATE '2026-01-01', NULL, 'West' "
        "UNION ALL SELECT DATE '2026-01-01', 8, NULL "
        "UNION ALL SELECT DATE '2026-01-01', 0, 'North'"
    )
    result = store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result["rows"] == [["2026-01-01", 0, "North"]]
    assert result["warnings"] == ["Omitted 3 rows with null mapped values"]


@pytest.mark.parametrize("sql,fields", [
    ("SELECT 'bad' AS x, 1 AS y", {"x": "x", "y": "y"}),
    ("SELECT 1 AS x, 'bad' AS y", {"x": "x", "y": "y"}),
    ("SELECT 1 AS x, 2 AS y, 3 AS category", {"x": "x", "y": "y", "category": "category"}),
    ("SELECT CAST('Infinity' AS DOUBLE) AS x, 2 AS y", {"x": "x", "y": "y"}),
    ("SELECT 1 AS x, CAST('NaN' AS DOUBLE) AS y", {"x": "x", "y": "y"}),
    ("SELECT 1 AS x, 2 AS y", {"x": "x", "y": "y", "category": "missing"}),
])
def test_scatter_invalid_result_contract(connection, template, payload, sql, fields):
    widget = template["report"]["layout"]["rows"][0]["widgets"][1]
    widget.update(type="scatter", fields=fields, sql=sql)
    result = Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result["status"] == "failed"
    assert result["error"]


@pytest.mark.parametrize(("kind", "fields"), [
    ("pie", {"x": "region", "y": "revenue"}),
    ("donut", {"category": "region"}),
    ("scatter", {"x": "region", "y": "revenue", "category": ""}),
    ("scatter", {"x": "region", "y": "revenue", "extra": "region"}),
])
def test_new_widget_field_mappings_are_validated(connection, template, payload, kind, fields):
    widget = template["report"]["layout"]["rows"][0]["widgets"][1]
    widget.update(type=kind, fields=fields)
    with pytest.raises(ValueError, match=f"Invalid fields for {kind} widget"):
        Quench(connection).render(template, payload)


@pytest.fixture
def candlestick():
    return {
        "name": "prices", "type": "candlestick", "title": "Prices", "span": 6,
        "sql": (
            "SELECT DATE '2026-01-01' AS day, 10 AS opening, 15 AS high, 8 AS low, 12 AS closing "
            "UNION ALL SELECT DATE '2026-01-02', 12, 12, 9, 9 "
            "UNION ALL SELECT DATE '2026-01-03', NULL, 12, 9, 10 "
            "UNION ALL SELECT NULL, 10, 12, 9, 10"
        ),
        "fields": {"x": "day", "open": "opening", "high": "high", "low": "low", "close": "closing"},
    }


def test_candlestick_renders_and_persists_ohlc_values(connection, template, payload, candlestick):
    template["report"]["layout"]["rows"][0]["widgets"][1] = candlestick
    store = Quench(connection)
    filename = store.generate(template, payload)
    result = store.get_report("sales-report", filename)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result == {
        "status": "success", "columns": ["day", "opening", "high", "low", "closing"],
        "rows": [["2026-01-01", 10, 15, 8, 12], ["2026-01-02", 12, 12, 9, 9]],
        "warnings": ["Omitted 2 rows with null mapped values"],
    }

    candlestick["sql"] = (
        "SELECT TIMESTAMP '2026-01-01 09:30:00' AS day, 10.10::DECIMAL(8,2) AS opening, "
        "12.00::DECIMAL(8,2) AS high, 9.00::DECIMAL(8,2) AS low, 11.00::DECIMAL(8,2) AS closing"
    )
    result = store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result["rows"] == [["2026-01-01T09:30:00", "10.10", "12.00", "9.00", "11.00"]]

    candlestick["sql"] += " WHERE false"
    result = store.render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result["rows"] == [] and result["warnings"] == []


@pytest.mark.parametrize("role", ["x", "open", "high", "low", "close"])
def test_candlestick_omits_null_mapped_values(connection, template, payload, candlestick, role):
    values = {"x": "DATE '2026-01-01'", "open": "10", "high": "15", "low": "8", "close": "12"}
    values[role] = "CAST(NULL AS DATE)" if role == "x" else "CAST(NULL AS INTEGER)"
    candlestick["sql"] = (
        f"SELECT {values['x']} AS day, {values['open']} AS opening, {values['high']} AS high, "
        f"{values['low']} AS low, {values['close']} AS closing"
    )
    template["report"]["layout"]["rows"][0]["widgets"][1] = candlestick
    result = Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result["status"] == "success"
    assert result["rows"] == []
    assert result["warnings"] == ["Omitted 1 rows with null mapped values"]


@pytest.mark.parametrize("sql,error", [
    ("SELECT '2026-01-01' AS day, 10 AS opening, 15 AS high, 8 AS low, 12 AS closing", "date/time"),
    ("SELECT DATE '2026-01-01' AS day, 'bad' AS opening, 15 AS high, 8 AS low, 12 AS closing", "numeric"),
    ("SELECT DATE '2026-01-01' AS day, 10 AS opening, 15 AS high, 8 AS low", "missing a mapped column"),
    ("SELECT DATE '2026-01-01' AS day, 10 AS opening, 9 AS high, 8 AS low, 8 AS closing", "low and high"),
    ("SELECT DATE '2026-01-01' AS day, 10 AS opening, 12 AS high, 11 AS low, 12 AS closing", "low and high"),
    ("SELECT DATE '2026-01-01' AS day, 10 AS opening, 12 AS high, 8 AS low, 13 AS closing", "low and high"),
    ("SELECT DATE '2026-01-01' AS day, 10 AS opening, 12 AS high, 11 AS low, 9 AS closing", "low and high"),
    ("SELECT DATE '2026-01-01' AS day, 10 AS opening, 9 AS high, 11 AS low, 10 AS closing", "low and high"),
    ("SELECT DATE '2026-01-01' AS day, 10 AS opening, CAST('Infinity' AS DOUBLE) AS high, 8 AS low, 12 AS closing", "finite"),
    ("SELECT DATE '2026-01-01' AS day, CAST('NaN' AS DOUBLE) AS opening, 15 AS high, 8 AS low, 12 AS closing", "finite"),
])
def test_candlestick_invalid_results_fail_only_the_widget(connection, template, payload, candlestick, sql, error):
    candlestick["sql"] = sql
    template["report"]["layout"]["rows"][0]["widgets"][1] = candlestick
    results = [widget["result"] for widget in Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"]]
    assert results[0]["status"] == "success"
    assert results[1]["status"] == "failed"
    assert error in results[1]["error"]


@pytest.mark.parametrize("change", [
    lambda fields: fields.pop("close"),
    lambda fields: fields.update(volume="volume"),
    lambda fields: fields.update(high=""),
])
def test_candlestick_requires_exact_ohlc_mappings(connection, template, payload, candlestick, change):
    change(candlestick["fields"])
    template["report"]["layout"]["rows"][0]["widgets"][1] = candlestick
    with pytest.raises(ValueError, match="Invalid fields for candlestick widget"):
        Quench(connection).render(template, payload)


@pytest.fixture
def combo():
    return {
        "name": "comparison", "type": "combo", "title": "Comparison", "span": 6,
        "sql": (
            "SELECT 'East' AS region, 10 AS sales, NULL::INTEGER AS target, 5 AS costs "
            "UNION ALL SELECT 'West', NULL, 30, 7 "
            "UNION ALL SELECT NULL, 5, 10, 3 "
            "UNION ALL SELECT 'North', 0, 0, 0"
        ),
        "series": [
            {"name": "sales", "type": "bar", "stack": "actual",
             "fields": {"x": "region", "y": "sales"}},
            {"name": "costs", "type": "bar", "stack": "actual",
             "fields": {"x": "region", "y": "costs"}},
            {"name": "target", "type": "line", "fields": {"x": "region", "y": "target"}},
        ],
    }


def test_combo_preserves_series_data_and_per_series_nulls(connection, template, payload, combo):
    template["report"]["layout"]["rows"][0]["widgets"][1] = combo
    store = Quench(connection)
    filename = store.generate(template, payload)
    widget = store.get_report("sales-report", filename)["report"]["layout"]["rows"][0]["widgets"][1]
    assert widget["series"] == combo["series"]
    assert widget["result"] == {
        "status": "success", "columns": ["region", "sales", "target", "costs"],
        "rows": [["East", 10, None, 5], ["West", None, 30, 7], [None, 5, 10, 3], ["North", 0, 0, 0]],
        "warnings": [
            "Series sales: null mapped values in 2 rows",
            "Series costs: null mapped values in 1 row",
            "Series target: null mapped values in 2 rows",
        ],
    }


@pytest.mark.parametrize("kind", ["bar", "line"])
def test_combo_supports_multiple_series_of_one_type(connection, template, payload, combo, kind):
    combo["series"] = [
        {"name": "sales", "type": kind, "fields": {"x": "day", "y": "sales"}},
        {"name": "target", "type": kind, "fields": {"x": "day", "y": "target"}},
    ]
    combo["sql"] = "SELECT DATE '2026-01-01' AS day, 10 AS sales, 20 AS target"
    template["report"]["layout"]["rows"][0]["widgets"][1] = combo
    result = Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"][1]["result"]
    assert result == {"status": "success", "columns": ["day", "sales", "target"],
                      "rows": [["2026-01-01", 10, 20]], "warnings": []}


@pytest.mark.parametrize("change,error", [
    (lambda w: w.pop("series"), "non-empty series"),
    (lambda w: w.update(series=[]), "non-empty series"),
    (lambda w: w.update(fields={"x": "region", "y": "sales"}), "fields on each series"),
    (lambda w: w["series"][1].update(name="sales"), "Duplicate combo series"),
    (lambda w: w["series"][1].update(type="pie"), "type must be bar, line, or candlestick"),
    (lambda w: w["series"][2].update(stack="actual"), "Only bar series can be stacked"),
    (lambda w: w["series"][0].update(axis="top"), "axis must be left or right"),
    (lambda w: w["series"][1].update(axis="right"), "Stacked series must use the same axis"),
    (lambda w: w["series"][0].update(stack="../bad"), "Stack name"),
    (lambda w: w["series"][0].update(fields={"x": "region"}), "Invalid fields"),
    (lambda w: w["series"][1]["fields"].update(x="another"), "same x column"),
])
def test_combo_rejects_invalid_series(connection, template, payload, combo, change, error):
    change(combo)
    template["report"]["layout"]["rows"][0]["widgets"][1] = combo
    with pytest.raises(ValueError, match=error):
        Quench(connection).render(template, payload)


def test_non_combo_widget_rejects_series(connection, template, payload, combo):
    template["report"]["layout"]["rows"][0]["widgets"][1]["series"] = combo["series"]
    with pytest.raises(ValueError, match="Only combo widgets support series"):
        Quench(connection).render(template, payload)


@pytest.fixture
def ohlcv_combo():
    return {
        "name": "ohlcv", "type": "combo", "title": "Price and volume", "span": 6,
        "sql": (
            "SELECT DATE '2026-01-01' AS day, 10 AS opening, 15 AS high, 8 AS low, "
            "12 AS closing, 100 AS volume "
            "UNION ALL SELECT DATE '2026-01-02', NULL, 15, 8, 12, 200 "
            "UNION ALL SELECT DATE '2026-01-03', 10, 15, 8, 12, NULL"
        ),
        "series": [
            {"name": "price", "type": "candlestick",
             "fields": {"x": "day", "open": "opening", "high": "high", "low": "low", "close": "closing"}},
            {"name": "volume", "type": "bar", "axis": "right", "fields": {"x": "day", "y": "volume"}},
        ],
    }


def test_combo_supports_candlesticks_and_secondary_axis(connection, template, payload, ohlcv_combo):
    template["report"]["layout"]["rows"][0]["widgets"][1] = ohlcv_combo
    store = Quench(connection)
    filename = store.generate(template, payload)
    widget = store.get_report("sales-report", filename)["report"]["layout"]["rows"][0]["widgets"][1]
    assert widget["series"] == ohlcv_combo["series"]
    assert widget["result"] == {
        "status": "success", "columns": ["day", "opening", "high", "low", "closing", "volume"],
        "rows": [["2026-01-01", 10, 15, 8, 12, 100], ["2026-01-02", None, 15, 8, 12, 200],
                 ["2026-01-03", 10, 15, 8, 12, None]],
        "warnings": ["Series price: null mapped values in 1 row",
                     "Series volume: null mapped values in 1 row"],
    }


@pytest.mark.parametrize("change,error", [
    (lambda w: w["series"][0].update(stack="prices"), "Only bar series can be stacked"),
    (lambda w: w["series"][0]["fields"].pop("close"), "Invalid fields for combo series"),
    (lambda w: w["series"][0]["fields"].update(x="other"), "same x column"),
    (lambda w: w["series"][1].update(axis=None), "axis must be left or right"),
])
def test_combo_candlestick_and_axis_validation(connection, template, payload, ohlcv_combo, change, error):
    change(ohlcv_combo)
    template["report"]["layout"]["rows"][0]["widgets"][1] = ohlcv_combo
    with pytest.raises(ValueError, match=error):
        Quench(connection).render(template, payload)


@pytest.mark.parametrize("sql,error", [
    ("SELECT '2026-01-01' AS day, 10 AS opening, 15 AS high, 8 AS low, 12 AS closing, 100 AS volume", "date/time"),
    ("SELECT DATE '2026-01-01' AS day, 10 AS opening, 15 AS high, 8 AS low, 100 AS volume", "missing a mapped column"),
    ("SELECT DATE '2026-01-01' AS day, 'bad' AS opening, 15 AS high, 8 AS low, 12 AS closing, 100 AS volume", "numeric"),
    ("SELECT DATE '2026-01-01' AS day, 10 AS opening, 9 AS high, 8 AS low, 12 AS closing, 100 AS volume", "low and high"),
    ("SELECT DATE '2026-01-01' AS day, CAST('NaN' AS DOUBLE) AS opening, 15 AS high, 8 AS low, 12 AS closing, 100 AS volume", "finite"),
])
def test_combo_candlestick_invalid_results(connection, template, payload, ohlcv_combo, sql, error):
    ohlcv_combo["sql"] = sql
    template["report"]["layout"]["rows"][0]["widgets"][1] = ohlcv_combo
    results = [widget["result"] for widget in Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"]]
    assert results[0]["status"] == "success"
    assert results[1]["status"] == "failed"
    assert error in results[1]["error"]


@pytest.mark.parametrize("sql,error", [
    ("SELECT 'East' AS region, 1 AS sales, 2 AS costs", "missing a mapped column"),
    ("SELECT 1 AS region, 1 AS sales, 2 AS costs, 3 AS target", "category or date/time"),
    ("SELECT 'East' AS region, 'bad' AS sales, 2 AS costs, 3 AS target", "numeric"),
    ("SELECT 'East' AS region, CAST('NaN' AS DOUBLE) AS sales, 2 AS costs, 3 AS target", "finite"),
])
def test_combo_invalid_results_fail_only_the_widget(connection, template, payload, combo, sql, error):
    combo["sql"] = sql
    template["report"]["layout"]["rows"][0]["widgets"][1] = combo
    results = [widget["result"] for widget in Quench(connection).render(template, payload)["report"]["layout"]["rows"][0]["widgets"]]
    assert results[0]["status"] == "success"
    assert results[1]["status"] == "failed"
    assert error in results[1]["error"]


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
