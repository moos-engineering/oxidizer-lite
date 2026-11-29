import importlib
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
    report_id = "reports_example.silver.render_report"
    assert set(dag["nodes"]) == {source_id, targets_id, report_id}
    assert set(dag["reverse_edges"][report_id]) == {source_id, targets_id}

    table_document = document("connections/local-table.yml")
    output_document = document("connections/local-reports.yml")
    schemas = {
        item["name"]: item
        for item in (document("schemas/observations.yml"), document("schemas/targets.yml"))
    }
    template = document("reports/observation-summary.yml")
    inputs = dag["nodes"][report_id]["inputs"]
    output = dict(dag["nodes"][report_id]["outputs"]["methods"][0])
    assert {item["alias"] for item in inputs} == {"observations", "targets"}
    for source_id in (source_id, targets_id):
        source = dag["nodes"][source_id]["outputs"]["methods"][0]
        assert source["connection"] == table_document["name"]
        assert source["schema"] in schemas
    assert all(item["methods"][0]["catalogs"][0]["connection"] == table_document["name"] for item in inputs)
    assert output["connection"] == output_document["name"] and output["template"] == template["name"]
    Quench.validate_template(template)
    records = custom.reports_router({}, {"node_name": "generate_observations"})
    targets = custom.reports_router({}, {"node_name": "generate_targets"})
    for name, items in (("report_observations", records), ("report_targets", targets)):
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

    monkeypatch.setattr(Crucible, "attach", attach)
    handler = DataHandler()
    connections = {table_document["name"]: table_document}
    batches = {}
    for item in inputs:
        method = item["methods"][0]
        result = handler.incoming_data(method, handler._task_connection(method, connections))
        assert result.is_final
        batches[item["alias"]] = result.data
    assert batches == {"observations": records, "targets": targets}
    payload = custom.reports_router(batches, {"node_name": "render_report", "run_id": "run-123"})
    assert payload["data"] == {"report_observations": records, "region_targets": targets}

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
    rows = report["report"]["layout"]["rows"]
    assert rows[0]["widgets"][0]["result"]["rows"] == [[3]]
    assert rows[0]["widgets"][1]["result"]["rows"] == [[60.0]]
    assert rows[0]["widgets"][2]["result"]["rows"] == [[60.0]]
    assert rows[1]["widgets"][0]["result"]["rows"] == [["East", 30.0, 25.0], ["West", 30.0, 35.0]]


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
        "reports-example/reports/observation_summary.yml",
    }
