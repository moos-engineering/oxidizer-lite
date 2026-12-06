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
  column; the query must return exactly one row. An optional `icon` is a
  non-empty UI-defined icon name. Quench preserves it in the rendered widget;
  the UI decides how to display it.
- **`bar`**: Displays values by category or date. Map `fields.x` to the
  category/date column and `fields.y` to a numeric column.
- **`line`**: Displays a series using the same category/date `fields.x` and
  numeric `fields.y` mappings as `bar`. Use SQL `ORDER BY` to control point
  order.
- **`pie`** and **`donut`**: Display proportions by category. Map
  `fields.category` to a text column and `fields.value` to a nonnegative,
  finite numeric column. Zero values are allowed.
- **`scatter`**: Displays points with numeric or date/time `fields.x` and
  numeric `fields.y`. An optional text `fields.category` identifies a series.
  Numeric mapped values must be finite.
- **`candlestick`**: Displays open, high, low, and close values per date/time.
  Map `fields.x` to a date/time column and `fields.open`, `fields.high`,
  `fields.low`, and `fields.close` to finite numeric columns.
- **`combo`**: Combines bar, line, and/or candlestick series from one query.
  Series share an x column and can use a primary or secondary y-axis.
- **`table`**: Displays all result columns and rows in query order. It does
  not use `fields` or `format`; use SQL to select and order its columns.

Rows use a 12-column grid. All widgets require `name`, `type`, `title`, `span`,
and `sql`. Widgets other than `table` and `combo` require `fields`; `combo`
requires `series` with a `fields` mapping for each series. Optional `format`
on non-table widgets has `style: integer`, or `style: currency` and an uppercase
three-letter `currency`. Bar, line, pie, donut, scatter, and candlestick rows
with null mapped values are omitted and reported in `warnings`; for scatter
this includes category when mapped. Table and combo rows retain nulls. Each widget's
`result` contains `status`, `columns`, `rows`, and `warnings`, or
`status: failed` and an `error`. A failed widget does not prevent independent
widgets from rendering. Date/time values are ISO strings, and decimal values
are strings to preserve precision in JSON.

For example:

```yaml
- name: count
  type: metric
  title: Observations
  icon: chart.bar
  span: 12
  sql: SELECT COUNT(*) AS count FROM observations
  fields:
    value: count
- name: by_region
  type: bar
  title: Amount by region
  span: 12
  sql: SELECT region, SUM(amount) AS total FROM observations GROUP BY region ORDER BY region
  fields:
    x: region
    y: total
- name: trend
  type: line
  title: Daily amount
  span: 12
  sql: SELECT day, SUM(amount) AS total FROM observations GROUP BY day ORDER BY day
  fields:
    x: day
    y: total
- name: details
  type: table
  title: Observations
  span: 12
  sql: SELECT day, amount FROM observations ORDER BY day
```

These are full-width widgets, so place them in separate layout rows.

Pie, donut, and scatter mappings:

```yaml
type: pie # or donut
fields:
  category: region
  value: revenue
```

```yaml
type: scatter
fields:
  x: observed_at
  y: amount
  category: region # optional
```

Candlestick widgets use one query row per candle:

```yaml
name: price_history
type: candlestick
title: Price history
span: 12
sql: SELECT observed_at, opening, high, low, closing FROM prices ORDER BY observed_at
fields:
  x: observed_at
  open: opening
  high: high
  low: low
  close: closing
```

The low must be no greater than the open, close, or high; the high must be no
less than the open, close, or low. Invalid values fail the widget. Use SQL to
choose the candle interval and order the rows. Volume is not supported.

Combo series reuse the bar and line mappings:

```yaml
name: revenue_vs_target
type: combo
title: Revenue vs target
span: 12
sql: SELECT day, online, in_store, target FROM daily_sales ORDER BY day
series:
  - name: online
    type: bar
    stack: sales
    fields: {x: day, y: online}
  - name: in_store
    type: bar
    stack: sales
    fields: {x: day, y: in_store}
  - name: target
    type: line
    fields: {x: day, y: target}
```

Series names must be unique. Each series has type `bar`, `line`, or
`candlestick`, and all must map `x` to the same column. Bar and line series
use `x` and `y`; candlesticks use `x`, `open`, `high`, `low`, and `close` and
require a date/time x column. Bar and line series accept a category or
date/time x column. Bar series with the same optional `stack` name form a
stack; line and candlestick series cannot specify `stack`. Stacked series
must use the same axis. Unstacked bars do not belong to a stack. Use SQL
`ORDER BY` to control point order.
The result retains all rows, including nulls, and reports a warning per series
for points with null mapped values. Consumers should omit those points only
from the affected series. All mapped numeric values must be finite, and
candlestick values must satisfy the same high/low bounds as standalone
candlesticks.

Each series may specify `axis: left` (the default) or `axis: right` (a
secondary y-axis). For example:

```yaml
name: price_and_volume
type: combo
title: Price and volume
span: 12
sql: SELECT day, open, high, low, close, volume FROM prices ORDER BY day
series:
  - name: price
    type: candlestick
    fields: {x: day, open: open, high: high, low: low, close: close}
  - name: volume
    type: bar
    axis: right
    fields: {x: day, y: volume}
```

The report stores the axis metadata; the client is responsible for displaying
the secondary scale.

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

Rendered reports are JSON and include a top-level `generated_at` timestamp in
UTC, formatted as an ISO 8601 string (for example, `2026-01-02T15:04:05.123456Z`).
S3 stores them at
`<connection-prefix>/<id>/<instance>-<UUID>.json`;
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
