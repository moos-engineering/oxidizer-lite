# Reports

Reports use `oxidizer-lite[duckdb]` and a version 1 YAML template stored through
Formula or Topology's config upload. Templates live alongside Formula configs:
S3 uses `reports/<name>.yml` under the Formula prefix; Redis uses
`oxidizer:reports:<name>`. The controller pins the template at invocation.

```yaml
templateVersion: 1
name: observation_summary
type: report
report:
  title: Observations
  data:
    - name: observations
  layout:
    rows:
      - name: summary
        widgets:
          - name: count
            type: metric
            title: Count
            span: 12
            sql: SELECT COUNT(*) AS count FROM observations
            fields:
              value: count
```

## Supported widgets

- **`metric`**: Displays one numeric value. Map `fields.value` to a result
  column; the query must return exactly one row.
- **`bar`**: Displays values by category or date. Map `fields.x` to the
  category/date column and `fields.y` to a numeric column.

Rows use a 12-column grid. Both widgets require `name`, `type`, `title`,
`span`, `sql`, and `fields`. An optional `format` has `style: integer`, or
`style: currency` and an uppercase three-letter `currency`. Bar rows with null
mapped values are omitted and reported in `warnings`. Each widget's `result` contains
`status`, `columns`, `rows`, and `warnings`, or `status: failed` and an
`error`. A failed widget does not prevent independent widgets from rendering.
Date/time values are ISO strings, and decimal values are strings to preserve
precision in JSON.

Widget SQL is a single read-only SELECT, including CTEs and joins. It may
reference declared datasets, but not qualified relations or table functions.
Each render has an isolated in-memory DuckDB connection with external access
and extension autoloading disabled.

Configure an output using a stored S3 or Redis connection and template name:

```yaml
outputs:
  methods:
    - method: report
      connection: report_bucket
      template: observation_summary
```

The handler returns a payload containing `id`, `name`, `instance`, and `data`:

```python
def handler(data, context):
    return {
        "id": "observation-report",
        "name": "Observation report",
        "instance": "site-1",
        "data": {"observations": data["observations"]},
    }
```

`data` must contain exactly the template's declared dataset names. Each dataset
can be a list of record mappings or a typed Arrow table. An empty list cannot
describe its columns; provide a typed empty Arrow table if empty results must
be queried. A dataset registration failure is shown on dependent widgets.
Each handler execution renders its supplied batch; inputs are not implicitly
combined across batches.

Rendered reports are JSON. S3 stores them at
`<connection-prefix>/<id>/<instance>-<UTC timestamp>-<unique suffix>.json`;
Redis stores them under `oxidizer:rendered_reports:<id>:<filename>`. IDs and
instances must be safe identifiers consisting of letters, digits, underscores,
hyphens, and dots, beginning with a letter or digit.

Configure report discovery in the API runtime YAML using Formula connection
names. This can coexist with `topology.oauth`:

```yaml
topology:
  reports:
    connections:
      - report_bucket
      - another_report_bucket
```

`GET /api/reports` returns `{"reports": ["report-id", ...]}`, combining and
deduplicating IDs across the configured connections. `GET /api/reports/<id>`
returns `{"reports": [{"connection": "report_bucket", "filename": "...json"}, ...]}`
with instances from all configured connections. Retrieve one with
`GET /api/reports/<id>/<filename>`. If the same filename exists in multiple
connections, retrieval returns HTTP 409; use the connection from the listing
as `?connection=<name>` to select it. A failed configured connection causes
discovery to fail rather than returning incomplete results. With no configured
connections, discovery returns empty lists.

The corresponding Topology methods and MCP tools are `list_report_ids()`,
`list_report_instances(report_id)`, and `get_discovered_report(report_id,
filename)`. Connection-qualified `list_reports(connection_name, report_id)`
and `get_report(connection_name, report_id, filename)` remain available; their
REST equivalents accept `?connection=<name>`. List template names with
`GET /api/report-templates` or the `list_report_templates` MCP tool.
