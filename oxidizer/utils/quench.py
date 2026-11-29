"""Render report templates and store their results in S3 or Redis."""

import json
import re
import uuid
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

from oxidizer.core.lattice import RedisConnection, S3Connection
from oxidizer.core.residue import Residue
from oxidizer.utils.crucible import _json_safe


_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*\Z")
_DATA_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_NUMERIC_TYPES = re.compile(r"^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|UHUGEINT|FLOAT|DOUBLE|DECIMAL)(\(|$)")


class RedisQuench:
    def __init__(self, connection: RedisConnection, residue: Residue | None = None):
        self.connection = connection
        self.residue = (residue or Residue()).bind(component_name="quench")
        self.backend = "redis"

    def save(self, report_id, filename, report):
        self.connection.client.json().set(f"oxidizer:rendered_reports:{report_id}:{filename}", "$", report)

    def list(self, report_id):
        prefix = f"oxidizer:rendered_reports:{report_id}:"
        return sorted((key.decode("utf-8") if isinstance(key, bytes) else key).removeprefix(prefix)
                      for key in self.connection.client.scan_iter(match=prefix + "*"))

    def list_ids(self):
        prefix = "oxidizer:rendered_reports:"
        ids = set()
        for key in self.connection.client.scan_iter(match=prefix + "*"):
            key = key.decode("utf-8") if isinstance(key, bytes) else key
            report_id, separator, filename = key.removeprefix(prefix).partition(":")
            if separator and _IDENTIFIER.fullmatch(report_id) and report_id not in {".", ".."} \
                    and _IDENTIFIER.fullmatch(filename) and filename.endswith(".json"):
                ids.add(report_id)
        return sorted(ids)

    def get(self, report_id, filename):
        result = self.connection.client.json().get(f"oxidizer:rendered_reports:{report_id}:{filename}")
        if result is None:
            raise LookupError("Report not found")
        return result


class S3Quench:
    def __init__(self, connection: S3Connection, residue: Residue | None = None):
        self.connection = connection
        self.residue = (residue or Residue()).bind(component_name="quench")
        self.backend = "s3"

    def save(self, report_id, filename, report):
        self.connection.client.put_object(Bucket=self.connection.bucket,
            Key=self.connection.object_key(f"{report_id}/{filename}"),
            Body=json.dumps(report, allow_nan=False).encode("utf-8"), ContentType="application/json")

    def _keys(self, prefix):
        token = None
        while True:
            options = {"Bucket": self.connection.bucket, "Prefix": prefix}
            if token:
                options["ContinuationToken"] = token
            page = self.connection.client.list_objects_v2(**options)
            yield from (item["Key"] for item in page.get("Contents", []))
            if not page.get("IsTruncated"):
                return
            next_token = page.get("NextContinuationToken")
            if not next_token or next_token == token:
                raise ValueError("Invalid S3 continuation token")
            token = next_token

    def list(self, report_id):
        prefix = self.connection.object_key(f"{report_id}/")
        return sorted(key.removeprefix(prefix) for key in self._keys(prefix) if key.endswith(".json"))

    def list_ids(self):
        prefix = self.connection.object_key("")
        ids = set()
        for key in self._keys(prefix):
            report_id, separator, filename = key.removeprefix(prefix).partition("/")
            if separator and _IDENTIFIER.fullmatch(report_id) and report_id not in {".", ".."} \
                    and _IDENTIFIER.fullmatch(filename) and filename.endswith(".json"):
                ids.add(report_id)
        return sorted(ids)

    def get(self, report_id, filename):
        response = self.connection.client.get_object(Bucket=self.connection.bucket,
            Key=self.connection.object_key(f"{report_id}/{filename}"))
        return json.load(response["Body"])


class Quench:
    @staticmethod
    def _identifier(value, label):
        if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value) or value in {".", ".."}:
            raise ValueError(f"{label} must be a safe identifier")
        return value

    @staticmethod
    def report_connection(value: S3Connection | RedisConnection | Mapping[str, Any]) -> S3Connection | RedisConnection:
        """Resolve a stored connection document to a report storage connection."""
        if isinstance(value, (S3Connection, RedisConnection)):
            return value
        if not isinstance(value, Mapping):
            raise ValueError("Report output requires an S3 or Redis connection")
        nested = value.get("connection", value)
        if not isinstance(nested, Mapping):
            raise ValueError("Report connection settings must be a mapping")
        settings = dict(nested)
        provider = settings.pop("provider", None)
        kind = settings.pop("type", provider or "")
        settings.pop("name", None)
        if kind == "s3":
            return S3Connection(**settings)
        if kind in {"redis", "valkey", "elasticache"}:
            return RedisConnection(provider=provider or kind, **settings)
        raise ValueError("Report output requires an S3 or Redis connection")

    @staticmethod
    def validate_template(template):
        """Validate the report envelope and layout before executing any SQL."""
        if not isinstance(template, Mapping) or set(template) != {"templateVersion", "name", "type", "report"}:
            raise ValueError("Report template must contain templateVersion, name, type, and report")
        if type(template["templateVersion"]) is not int or template["templateVersion"] != 1 or template["type"] != "report":
            raise ValueError("Report template must have templateVersion 1 and type report")
        Quench._identifier(template["name"], "Template name")
        report = template["report"]
        if not isinstance(report, Mapping) or set(report) - {"title", "description", "data", "layout"}:
            raise ValueError("Invalid report body")
        if not isinstance(report.get("title"), str) or not report["title"].strip():
            raise ValueError("Report title must be a non-empty string")
        if "description" in report and not isinstance(report["description"], str):
            raise ValueError("Report description must be a string")
        datasets = report.get("data")
        if not isinstance(datasets, list):
            raise ValueError("Report data must be a list")
        names = set()
        for dataset in datasets:
            if not isinstance(dataset, Mapping) or set(dataset) != {"name"}:
                raise ValueError("Each report dataset requires only a name")
            name = dataset["name"]
            if not isinstance(name, str) or not _DATA_NAME.fullmatch(name) or name.casefold() in names:
                raise ValueError("Report dataset names must be unique SQL identifiers")
            names.add(name.casefold())
        layout = report.get("layout")
        if not isinstance(layout, Mapping) or set(layout) != {"rows"} or not isinstance(layout["rows"], list):
            raise ValueError("Report layout must contain a rows list")
        row_names, widget_names = set(), set()
        for row in layout["rows"]:
            if not isinstance(row, Mapping) or set(row) != {"name", "widgets"} or not isinstance(row["widgets"], list):
                raise ValueError("Each report row requires name and widgets")
            name = Quench._identifier(row["name"], "Row name")
            if name in row_names:
                raise ValueError(f"Duplicate report row: {name}")
            row_names.add(name)
            total = 0
            for widget in row["widgets"]:
                if not isinstance(widget, Mapping) or set(widget) - {"name", "type", "title", "span", "sql", "fields", "format"}:
                    raise ValueError("Invalid report widget")
                name = Quench._identifier(widget.get("name"), "Widget name")
                if name in widget_names:
                    raise ValueError(f"Duplicate report widget: {name}")
                widget_names.add(name)
                kind = widget.get("type")
                if kind not in {"metric", "bar"}:
                    raise ValueError(f"Unsupported widget type: {kind}")
                if not isinstance(widget.get("title"), str) or not widget["title"].strip():
                    raise ValueError("Widget title must be a non-empty string")
                span = widget.get("span")
                if type(span) is not int or not 1 <= span <= 12:
                    raise ValueError("Widget span must be an integer from 1 to 12")
                total += span
                if not isinstance(widget.get("sql"), str) or not widget["sql"].strip():
                    raise ValueError("Widget SQL must be a non-empty string")
                fields = widget.get("fields")
                expected = {"value"} if kind == "metric" else {"x", "y"}
                if not isinstance(fields, Mapping) or set(fields) != expected or any(not isinstance(v, str) or not v for v in fields.values()):
                    raise ValueError(f"Invalid fields for {kind} widget")
                formatting = widget.get("format")
                if formatting is not None:
                    if not isinstance(formatting, Mapping) or formatting.get("style") not in {"integer", "currency"}:
                        raise ValueError("Invalid widget format")
                    keys = {"style", "currency"} if formatting["style"] == "currency" else {"style"}
                    if set(formatting) != keys or (formatting["style"] == "currency" and
                                                    not re.fullmatch(r"[A-Z]{3}", str(formatting.get("currency", "")))):
                        raise ValueError("Invalid widget format")
            if total > 12:
                raise ValueError("Widget spans exceed 12 columns")
        return template

    @staticmethod
    def _check_query(engine, sql, names):
        statements = engine.extract_statements(sql)
        if len(statements) != 1 or str(statements[0].type) != "StatementType.SELECT":
            raise ValueError("Widget SQL must be one SELECT query")
        tree = json.loads(engine.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0])
        if tree.get("error"):
            raise ValueError("Unable to parse widget SQL")

        def inspect(node, ctes):
            if isinstance(node, dict):
                cte_map = node.get("cte_map")
                if isinstance(cte_map, dict):
                    ctes = ctes | {item["key"].casefold() for item in cte_map.get("map", [])}
                if node.get("type") == "TABLE_FUNCTION":
                    raise ValueError("Table functions are not allowed in report SQL")
                if node.get("type") == "BASE_TABLE" and (node.get("schema_name") or node.get("catalog_name")):
                    raise ValueError("Qualified relations are not allowed in report SQL")
                if node.get("type") == "BASE_TABLE" and node["table_name"].casefold() not in names | ctes:
                    raise ValueError(f"Undeclared report dataset: {node['table_name']}")
                for value in node.values():
                    inspect(value, ctes)
            elif isinstance(node, list):
                for value in node:
                    inspect(value, ctes)

        inspect(tree, set())
        dependencies = engine.get_table_names(sql)
        undeclared = {name for name in dependencies if name.casefold() not in names}
        if undeclared:
            raise ValueError(f"Undeclared report datasets: {', '.join(sorted(undeclared))}")
        return dependencies

    @staticmethod
    def _render_widget(engine, widget, names, failed_datasets):
        dependencies = Quench._check_query(engine, widget["sql"], names)
        failures = [failed_datasets[name.casefold()] for name in dependencies if name.casefold() in failed_datasets]
        if failures:
            raise ValueError("; ".join(failures))
        cursor = engine.execute(widget["sql"])
        columns = [column[0] for column in cursor.description]
        if len({name.casefold() for name in columns}) != len(columns):
            raise ValueError("Widget result columns must be unique")
        fields = widget["fields"]
        if any(field not in columns for field in fields.values()):
            raise ValueError("Widget result is missing a mapped column")
        numeric = fields["value"] if widget["type"] == "metric" else fields["y"]
        if not _NUMERIC_TYPES.match(str(cursor.description[columns.index(numeric)][1])):
            raise ValueError("Widget value column must be numeric")
        if widget["type"] == "bar":
            x_type = str(cursor.description[columns.index(fields["x"])][1])
            if not (x_type in {"VARCHAR", "DATE", "TIME", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE"} or x_type.startswith("TIMESTAMP")):
                raise ValueError("Bar x column must be a category or date/time")
        rows = cursor.fetchall()
        if widget["type"] == "metric" and len(rows) != 1:
            raise ValueError("Metric query must return exactly one row")
        warnings = []
        if widget["type"] == "bar":
            x, y = columns.index(fields["x"]), columns.index(fields["y"])
            filtered = [row for row in rows if row[x] is not None and row[y] is not None]
            if len(filtered) != len(rows):
                warnings.append(f"Omitted {len(rows) - len(filtered)} rows with null mapped values")
            rows = filtered
        return {"status": "success", "columns": columns, "rows": _json_safe(rows), "warnings": warnings}

    def __init__(self, connection: S3Connection | RedisConnection | Mapping[str, Any], residue: Residue | None = None):
        connection = self.report_connection(connection)
        self.connection = connection
        self.residue = (residue or Residue()).bind(component_name="quench")
        if isinstance(connection, S3Connection):
            self.quench = S3Quench(connection, self.residue)
        elif isinstance(connection, RedisConnection):
            self.quench = RedisQuench(connection, self.residue)
        else:
            raise ValueError("Unsupported connection type.")

    def render(self, template, payload):
        self.validate_template(template)
        if not isinstance(payload, Mapping):
            raise ValueError("Report payload must be a mapping")
        report_id = self._identifier(payload.get("id"), "Report id")
        instance = self._identifier(payload.get("instance"), "Report instance")
        if not isinstance(payload.get("name"), str) or not payload["name"].strip():
            raise ValueError("Report name must be a non-empty string")
        data = payload.get("data")
        if not isinstance(data, Mapping):
            raise ValueError("Report payload data must be a mapping")
        declared = [dataset["name"] for dataset in template["report"]["data"]]
        if set(data) != set(declared):
            raise ValueError("Report payload data must match the declared datasets")
        try:
            import duckdb
            import pyarrow
        except ImportError as exc:
            raise ImportError("Install oxidizer-lite[duckdb] to render reports") from exc
        rendered = {"id": report_id, "name": payload["name"], "instance": instance,
                    "template": template["name"], "report": dict(template["report"])}
        rows = []
        with duckdb.connect(config={"enable_external_access": "false", "autoload_known_extensions": "false",
                                    "autoinstall_known_extensions": "false"}) as engine:
            reserved = {row[0].casefold() for row in engine.execute("SELECT keyword_name FROM duckdb_keywords() WHERE keyword_category = 'reserved'").fetchall()}
            if any(name.casefold() in reserved for name in declared):
                raise ValueError("Report dataset names must not be reserved SQL keywords")
            failed_datasets = {}
            for name in declared:
                try:
                    value = data[name]
                    if isinstance(value, list):
                        if not value or any(not isinstance(record, Mapping) for record in value):
                            raise ValueError("must contain records or be a typed Arrow table")
                        columns = list(dict.fromkeys(key for record in value for key in record))
                        if not columns or any(not isinstance(key, str) for key in columns):
                            raise ValueError("records must have named columns")
                        value = pyarrow.table({key: [record.get(key) for record in value] for key in columns})
                    engine.register(name, value)
                except (ValueError, TypeError, duckdb.Error, pyarrow.ArrowException) as exc:
                    failed_datasets[name.casefold()] = f"Dataset {name} could not be registered: {exc}"
            for row in template["report"]["layout"]["rows"]:
                widgets = []
                for widget in row["widgets"]:
                    try:
                        result = self._render_widget(engine, widget, {name.casefold() for name in declared}, failed_datasets)
                    except (duckdb.Error, ValueError) as exc:
                        result = {"status": "failed", "error": str(exc)}
                    widgets.append({**widget, "result": result})
                rows.append({**row, "widgets": widgets})
        rendered["report"]["layout"] = {"rows": rows}
        return json.loads(json.dumps(_json_safe(rendered), allow_nan=False))

    def generate(self, template, payload):
        report = self.render(template, payload)
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        filename = f"{report['instance']}-{timestamp}-{uuid.uuid4().hex}.json"
        self.quench.save(report["id"], filename, report)
        return filename

    def list_reports(self, report_id):
        return self.quench.list(self._identifier(report_id, "Report id"))

    def list_report_ids(self):
        """List IDs with rendered reports in this connection."""
        return self.quench.list_ids()

    def get_report(self, report_id, filename):
        return self.quench.get(self._identifier(report_id, "Report id"), self._identifier(filename, "Report filename"))
