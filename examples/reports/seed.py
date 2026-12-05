"""Provision the RustFS buckets and upload the reports example configs."""

import hashlib
import time
from pathlib import Path
from urllib.request import Request, urlopen

import boto3
import yaml
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import ClientError, EndpointConnectionError

from oxidizer import Formula, S3Connection


ROOT = Path(__file__).parent


def _document(path):
    return yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))


def _enable_tables(settings, bucket):
    url = f"{settings['endpoint_url'].rstrip('/')}/iceberg/v1/buckets/{bucket}"
    request = AWSRequest(method="PUT", url=url, data=b"",
                         headers={"x-amz-content-sha256": hashlib.sha256(b"").hexdigest()})
    credentials = Credentials(settings["access_key_id"], settings["secret_access_key"])
    SigV4Auth(credentials, "s3", settings["region_name"]).add_auth(request)
    with urlopen(Request(url, data=b"", headers=dict(request.headers), method="PUT"), timeout=30) as response:
        if response.status != 200:
            raise RuntimeError(f"Could not enable Iceberg warehouse: HTTP {response.status}")


def main():
    settings = _document("runtime.yml")["formula"]
    workflow = _document("workflows/reports.yml")
    connections = [_document("connections/local-table.yml"), _document("connections/local-reports.yml")]
    schemas = [_document("schemas/observations.yml"), _document("schemas/targets.yml"),
               _document("schemas/ohlcv.yml")]
    template = _document("reports/observation-summary.yml")
    client = boto3.client(
        "s3", endpoint_url=settings["endpoint_url"],
        aws_access_key_id=settings["access_key_id"],
        aws_secret_access_key=settings["secret_access_key"],
        region_name=settings["region_name"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      connect_timeout=3, read_timeout=10, retries={"max_attempts": 0}),
    )
    for attempt in range(60):
        try:
            client.list_buckets()
            break
        except EndpointConnectionError:
            if attempt == 59:
                raise
            time.sleep(1)
    table_bucket = connections[0]["connection"]["aws_s3_table_bucket"]
    for bucket in (settings["bucket"], table_bucket, connections[1]["connection"]["bucket"]):
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
            client.create_bucket(Bucket=bucket)
    _enable_tables(settings, table_bucket)
    formula = Formula(S3Connection(bucket=settings["bucket"], prefix=settings["prefix"], client=client))
    formula.create_formula_config(workflow["name"], workflow)
    for connection in connections:
        formula.create_formula_connection(connection["name"], connection)
    for schema in schemas:
        formula.create_formula_schema(schema["name"], schema)
    formula.create_formula_report(template["name"], template)
    print(f"Ready to invoke {workflow['name']}", flush=True)


if __name__ == "__main__":
    main()
