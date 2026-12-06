import importlib
from datetime import date
from io import BytesIO
from pathlib import Path

import pytest
import yaml

from oxidizer import Crucible, DataHandler, Formula, Reagent, S3Connection
from oxidizer.utils.quench import Quench


ROOT = Path(__file__).parents[2] / "examples/reports"


def document(path):
    return yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))


def test_reports_example_sql_and_report_flow(monkeypatch):
    pytest.importorskip("duckdb")
    pytest.importorskip("pyarrow")
    custom = importlib.import_module("examples.reports.custom")

    workflow = document("workflows/reports.yml")
    dag = Formula(S3Connection(bucket="unused", client=object())).dag(workflow["name"], workflow["workflow"])
    source_id = "reports_example.bronze.generate_observations"
    targets_id = "reports_example.bronze.generate_targets"
    ohlcv_id = "reports_example.bronze.generate_ohlcv"
    report_id = "reports_example.silver.render_report"
    assert set(dag["nodes"]) == {source_id, targets_id, ohlcv_id, report_id}
    assert set(dag["reverse_edges"][report_id]) == {source_id, targets_id, ohlcv_id}

    table_document = document("connections/local-table.yml")
    output_document = document("connections/local-reports.yml")
    schemas = {
        item["name"]: item
        for item in (document("schemas/observations.yml"), document("schemas/targets.yml"),
                     document("schemas/ohlcv.yml"))
    }
    template = document("reports/observation-summary.yml")
    inputs = dag["nodes"][report_id]["inputs"]
    output = dict(dag["nodes"][report_id]["outputs"]["methods"][0])
    assert {item["alias"] for item in inputs} == {"observations", "targets", "ohlcv"}
    for source_id in (source_id, targets_id, ohlcv_id):
        source = dag["nodes"][source_id]["outputs"]["methods"][0]
        assert source["connection"] == table_document["name"]
        assert source["schema"] in schemas
    assert all(item["methods"][0]["catalogs"][0]["connection"] == table_document["name"] for item in inputs)
    assert output["connection"] == output_document["name"] and output["template"] == template["name"]
    Quench.validate_template(template)
    records = custom.reports_router({}, {"node_name": "generate_observations"})
    targets = custom.reports_router({}, {"node_name": "generate_targets"})
    ohlcv = custom.reports_router({}, {"node_name": "generate_ohlcv"})
    for name, items in (("report_observations", records), ("report_targets", targets), ("report_ohlcv", ohlcv)):
        context = Crucible._schema_context(schemas[name])
        _, normalized, options = Crucible._prepare_upsert(context, items)
        assert len(normalized) == len(items) and options["update_columns"] == []

    def attach(crucible, bucket, catalog):
        engine = crucible.adapter.engine
        engine.execute(f"ATTACH ':memory:' AS {catalog}")
        engine.execute(f"CREATE SCHEMA {catalog}.analytics")
        engine.execute(f"CREATE TABLE {catalog}.analytics.observations (id BIGINT, region VARCHAR, amount DOUBLE)")
        engine.executemany(f"INSERT INTO {catalog}.analytics.observations VALUES (?, ?, ?)",
                           [(row["id"], row["region"], row["amount"]) for row in records])
        engine.execute(f"CREATE TABLE {catalog}.analytics.region_targets (region VARCHAR, target DOUBLE)")
        engine.executemany(f"INSERT INTO {catalog}.analytics.region_targets VALUES (?, ?)",
                           [(row["region"], row["target"]) for row in targets])
        engine.execute(f"CREATE TABLE {catalog}.analytics.ohlcv "
                       "(day DATE, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume BIGINT)")
        engine.executemany(f"INSERT INTO {catalog}.analytics.ohlcv VALUES (?, ?, ?, ?, ?, ?)",
                           [(row["day"], row["open"], row["high"], row["low"], row["close"], row["volume"])
                            for row in ohlcv])

    monkeypatch.setattr(Crucible, "attach", attach)
    handler = DataHandler()
    connections = {table_document["name"]: table_document}
    batches = {}
    for item in inputs:
        method = item["methods"][0]
        result = handler.incoming_data(method, handler._task_connection(method, connections))
        assert result.is_final
        batches[item["alias"]] = result.data
    read_ohlcv = [{**row, "day": date.fromisoformat(row["day"])} for row in ohlcv]
    assert batches == {"observations": records, "targets": targets, "ohlcv": read_ohlcv}
    payload = custom.reports_router(batches, {"node_name": "render_report", "run_id": "run-123"})
    assert payload["data"] == {"report_observations": records, "region_targets": targets, "price_history": read_ohlcv}

    class MemoryS3:
        def __init__(self):
            self.objects = {}

        def put_object(self, Bucket, Key, Body, ContentType):
            self.objects[Bucket, Key] = Body

        def get_object(self, Bucket, Key):
            return {"Body": BytesIO(self.objects[Bucket, Key])}

    client = MemoryS3()
    connection = S3Connection(bucket="reports-output", prefix="rendered", client=client)
    output["template_document"] = template

    class MemoryCatalyst:
        def __init__(self):
            self.acks = []

        def create_consumer_group(self, stream, group):
            pass

        def read_from_stream(self, *args, **kwargs):
            return [("task-1", {"message": {
                "type": "start_node", "formula_id": workflow["name"], "run_id": "run-123",
                "node_id": report_id, "layer_id": "reports_example.silver",
                "node": {**dag["nodes"][report_id], "outputs": {"methods": [output]}},
                "connections": {table_document["name"]: table_document, output_document["name"]: connection},
                "checkpoint_metadata": {"node_id": report_id},
            }})]

        def write_to_stream(self, stream, message):
            return "1-0"

        def ack_message(self, stream, group, message_id, consumer_name=None):
            self.acks.append(message_id)

    catalyst = MemoryCatalyst()
    reagent = Reagent(catalyst, auto_react=False)
    assert reagent.react()(custom.reports_router)() == payload
    assert catalyst.acks == ["task-1"]
    filenames = [key.removeprefix("rendered/observation-summary/") for _, key in client.objects]
    assert len(filenames) == 1
    filename = filenames[0]
    assert filename.startswith("run-123-")
    assert ("reports-output", f"rendered/observation-summary/{filename}") in client.objects
    report = Quench(connection).get_report("observation-summary", filename)
    widgets = {widget["name"]: widget for row in report["report"]["layout"]["rows"] for widget in row["widgets"]}
    assert {widget["type"] for widget in widgets.values()} == {
        "metric", "bar", "line", "table", "pie", "donut", "scatter", "combo", "candlestick",
    }
    assert all(widget["result"]["status"] == "success" for widget in widgets.values())
    assert {name: widgets[name]["icon"] for name in ("observation_count", "total_amount", "target_amount")} == {
        "observation_count": "number", "total_amount": "sum", "target_amount": "target",
    }
    assert widgets["observation_count"]["result"]["rows"] == [[3]]
    assert widgets["total_amount"]["result"]["rows"] == [[60.0]]
    assert widgets["target_amount"]["result"]["rows"] == [[60.0]]
    assert widgets["amount_by_region"]["result"]["rows"] == [["East", 30.0, 25.0], ["West", 30.0, 35.0]]
    assert widgets["amount_by_observation"]["result"]["rows"] == [["1", 10.0], ["2", 20.0], ["3", 30.0]]
    assert widgets["amount_share"]["result"]["rows"] == [["East", 30.0], ["West", 30.0]]
    assert widgets["target_share"]["result"]["rows"] == [["East", 25.0], ["West", 35.0]]
    assert widgets["observation_details"]["result"]["rows"] == [[1, "East", 10.0], [2, "East", 20.0], [3, "West", 30.0]]
    assert widgets["observation_scatter"]["result"]["rows"] == [[1, 10.0, "East"], [2, 20.0, "East"], [3, 30.0, "West"]]
    assert widgets["amount_vs_target"]["result"]["rows"] == [["East", 30.0, 25.0], ["West", 30.0, 35.0]]
    stacked = widgets["amount_by_region_and_range"]
    assert stacked["series"] == [
        {"name": "under_20", "type": "bar", "stack": "amount", "fields": {"x": "region", "y": "under_20"}},
        {"name": "at_least_20", "type": "bar", "stack": "amount", "fields": {"x": "region", "y": "at_least_20"}},
    ]
    assert stacked["result"]["columns"] == ["region", "under_20", "at_least_20"]
    assert stacked["result"]["rows"] == [["East", 10.0, 20.0], ["West", 0.0, 30.0]]
    candlestick = widgets["observation_ohlc"]
    assert candlestick["result"]["columns"] == ["period", "open", "high", "low", "close"]
    assert candlestick["result"]["rows"] == [
        ["2026-01-02", 100.0, 105.0, 99.0, 104.0],
        ["2026-01-05", 104.0, 106.0, 101.0, 102.0],
        ["2026-01-06", 102.0, 108.0, 101.0, 107.0],
    ]
    ohlcv_widget = widgets["price_and_volume"]
    assert ohlcv_widget["series"] == [
        {"name": "price", "type": "candlestick",
         "fields": {"x": "period", "open": "open", "high": "high", "low": "low", "close": "close"}},
        {"name": "volume", "type": "bar", "axis": "right", "fields": {"x": "period", "y": "volume"}},
    ]
    assert ohlcv_widget["result"]["columns"] == ["period", "open", "high", "low", "close", "volume"]
    assert ohlcv_widget["result"]["rows"] == [
        ["2026-01-02", 100.0, 105.0, 99.0, 104.0, 120000],
        ["2026-01-05", 104.0, 106.0, 101.0, 102.0, 150000],
        ["2026-01-06", 102.0, 108.0, 101.0, 107.0, 175000],
    ]


def test_reports_seed_uploads_all_example_documents(monkeypatch):
    seed = importlib.import_module("examples.reports.seed")

    class MemoryS3:
        def __init__(self):
            self.objects = {}

        def list_buckets(self):
            return {}

        def head_bucket(self, Bucket):
            return {}

        def put_object(self, Bucket, Key, Body, ContentType):
            self.objects[Bucket, Key] = yaml.safe_load(Body)

    client = MemoryS3()
    enabled = []
    monkeypatch.setattr(seed.boto3, "client", lambda *args, **kwargs: client)
    monkeypatch.setattr(seed, "_enable_tables", lambda settings, bucket: enabled.append(bucket))
    seed.main()
    assert enabled == ["reports-tables"]
    assert {key for bucket, key in client.objects if bucket == "reports-config"} == {
        "reports-example/formulas/reports_example.yml",
        "reports-example/connections/reports_lake.yml",
        "reports-example/connections/reports_bucket.yml",
        "reports-example/schemas/report_observations.yml",
        "reports-example/schemas/report_targets.yml",
        "reports-example/schemas/report_ohlcv.yml",
        "reports-example/reports/observation_summary.yml",
    }
