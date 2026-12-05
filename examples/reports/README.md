# Reports example

This example uses Redis for workflow messages and RustFS for Formula
configuration, Iceberg tables, and rendered reports.

The workflow has four nodes:

1. `generate_observations` writes three records to an Iceberg table.
2. `generate_targets` writes two regional targets to another table.
3. `generate_ohlcv` writes three sample OHLCV records to a third table.
4. `render_report` reads all three tables with SQL and produces a report.

[custom.py](custom.py) contains the Reagent handler router. Reagent supplies
input batches by alias: `render_report` maps `data["observations"]` to the
template dataset `report_observations` and `data["targets"]` to
`region_targets`, and `data["ohlcv"]` to `price_history`. Its report instance
is the run ID.

## Setup

The [Compose stack](compose.yml) follows the Redis quickstart and starts Redis,
RustFS, the controller, and the API. Its seed service creates the buckets,
enables the RustFS Iceberg catalog, and uploads the example configuration.
It builds the runtime and API images from this checkout; building the API
image requires network access to download the documentation-search model.
The credentials are for local development only.

```bash
cd examples/reports
docker compose up --build -d
docker compose logs seed
```

Wait for `Ready to invoke reports_example`. The example's [runtime.yml](runtime.yml)
and [connections](connections/) use the Docker hostnames `redis` and `rustfs`.
Redis and RustFS are also exposed on localhost ports `6387` and `9030`.

The seed service uploads these YAML documents through Formula:

- [reports.yml](workflows/reports.yml)
- [local-table.yml](connections/local-table.yml)
- [local-reports.yml](connections/local-reports.yml)
- [observations.yml](schemas/observations.yml)
- [targets.yml](schemas/targets.yml)
- [ohlcv.yml](schemas/ohlcv.yml)
- [observation-summary.yml](reports/observation-summary.yml)

Run your existing Reagent worker with `reports_router` as its handler, on the
Compose network or with endpoints adjusted for your environment. The Compose
stack does not start a worker: the bundled Docker `app.worker` passes only
the first input to custom routers, whereas this example requires all three aliases.

Once the worker and API are ready, invoke the workflow:

```bash
curl --fail-with-body --silent --show-error \
  -X POST http://localhost:8037/api/invocations \
  -H 'Content-Type: application/json' \
  -d '{"formula_id":"reports_example"}'
```

Use the returned `run_id` to check the run:

```bash
curl --fail-with-body \
  "http://localhost:8037/api/formulas/reports_example/runs/<run_id>"
```

After the run succeeds, use Topology to discover and retrieve the report.
The [runtime configuration](runtime.yml) registers `reports_bucket` for
discovery:

```bash
curl --fail-with-body http://localhost:8037/api/reports
curl --fail-with-body http://localhost:8037/api/reports/observation-summary
curl --fail-with-body "http://localhost:8037/api/reports/observation-summary/<filename>"
```

The instance listing includes each filename and its connection. If a filename
occurs in multiple configured connections, add `?connection=<name>` when
retrieving it.

The report should show **3** observations, a total amount of **60**, a total
target of **60**, and an amount of **30** in each region. It includes examples
of `metric`, `bar`, `line`, `table`, `pie`, `donut`, `scatter`, `combo`, and
`candlestick` widgets. The metrics include example Apple SF Symbols icon names;
clients decide how to display them. The combo compares the regional amounts with the East and West
targets, **25** and **35**. A stacked bar combo splits each region's amount
between observations below 20 and those at least 20: East has **10 + 20** and
West has **0 + 30**. The OHLCV combo displays sample prices as candlesticks and
volume bars on a secondary axis; its values are illustrative, not market data.
Clients must support a widget type to display it. Reports are stored under
`rendered/observation-summary/` in `reports-output`.

All three tables use insert-only upserts, so rerunning does not duplicate records;
each run creates a new report. Each input fits in one SQL batch in this
example. Larger inputs are processed in batches rather than accumulated into
one report.

To stop the example's services, run `docker compose down`.
