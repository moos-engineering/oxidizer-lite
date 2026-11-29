"""Generate example records and map SQL results into a report payload."""

def generate_observations(data, context):
    return [
        {"id": 1, "region": "East", "amount": 10.0},
        {"id": 2, "region": "East", "amount": 20.0},
        {"id": 3, "region": "West", "amount": 30.0},
    ]


def generate_targets(data, context):
    return [
        {"region": "East", "target": 25.0},
        {"region": "West", "target": 35.0},
    ]


def render_report(data, context):
    return {
        "id": "observation-summary",
        "name": "Observation summary",
        "instance": context["run_id"],
        "data": {
            "report_observations": data["observations"],
            "region_targets": data["targets"],
        },
    }


def reports_router(data, context):
    routes = {
        "generate_observations": generate_observations,
        "generate_targets": generate_targets,
        "render_report": render_report,
    }
    node_name = context.get("node_name")
    if node_name not in routes:
        raise ValueError(f"Unknown reports example node: {node_name}")
    return routes[node_name](data, context)
