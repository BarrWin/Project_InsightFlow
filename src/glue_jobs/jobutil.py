"""Shared by the silver and gold jobs: reading bronze and publishing tables.

Publishing is safe to repeat and never leaves a half-written table. Each run writes to a
new folder. The Glue Catalog is pointed at the new folders only after every table is saved,
so a failed run leaves the last good data in place.
"""

import json
import sys
import traceback
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

KEEP_RUNS = 3


def read_args(argv):
    args = {}
    for i, item in enumerate(argv[:-1]):
        if item.startswith("--"):
            args[item[2:]] = argv[i + 1]
    return args


def split_s3(uri):
    bucket, _, prefix = uri.removeprefix("s3://").partition("/")
    return bucket, prefix


def has_files(path):
    """Webhook folders do not exist until the first event arrives."""
    if not path.startswith("s3://"):
        return Path(path).exists() and any(Path(path).rglob("*.json"))
    import boto3

    bucket, prefix = split_s3(path)
    answer = boto3.client("s3").list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return answer.get("KeyCount", 0) > 0


def read_json(spark, path, schema):
    if not has_files(path):
        print(f"No files yet: {path}")
        return spark.createDataFrame([], schema)
    return spark.read.schema(schema).option("recursiveFileLookup", "true").json(path)


class Publisher:
    def __init__(self, spark, root, database=None, glue=None, s3=None):
        self.spark, self.root, self.database = spark, root.rstrip("/"), database
        self.glue, self.s3 = glue, s3
        self.run = datetime.now(timezone.utc).strftime("run_%Y%m%dT%H%M%SZ")
        self.saved = {}

    def save(self, name, frame):
        location = f"{self.root}/{name}/{self.run}"
        frame.coalesce(1).write.mode("overwrite").parquet(location)
        rows = self.spark.read.parquet(location).count()
        self.saved[name] = (location, frame.dtypes)
        print(f"{name}: {rows} rows")
        return self.spark.read.parquet(location)

    def go_live(self):
        """Switches every saved table to this run, then removes old runs."""
        if not self.database:
            return
        import boto3

        glue = self.glue or boto3.client("glue")
        for name, (location, columns) in self.saved.items():
            table = {
                "Name": name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"classification": "parquet", "EXTERNAL": "TRUE"},
                "StorageDescriptor": {
                    "Columns": [{"Name": c, "Type": t} for c, t in columns],
                    "Location": f"{location}/",
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                    },
                },
            }
            try:
                glue.update_table(DatabaseName=self.database, TableInput=table)
            except glue.exceptions.EntityNotFoundException:
                glue.create_table(DatabaseName=self.database, TableInput=table)
            self.remove_old_runs(name)

    def remove_old_runs(self, name):
        import boto3

        s3 = self.s3 or boto3.client("s3")
        bucket, prefix = split_s3(f"{self.root}/{name}/")
        pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        keys = [item["Key"] for page in pages for item in page.get("Contents", [])]
        runs = sorted({k[len(prefix) :].split("/")[0] for k in keys if k[len(prefix) :].startswith("run_")})
        old = set(runs[:-KEEP_RUNS])
        for key in keys:
            if key[len(prefix) :].split("/")[0].removesuffix("_$folder$") in old:
                s3.delete_object(Bucket=bucket, Key=key)


def latest_path(glue, database, table):
    return glue.get_table(DatabaseName=database, Name=table)["Table"]["StorageDescriptor"]["Location"]


def new_spark(name):
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName(name).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_job(name, work):
    """Runs a job and tells Slack if it fails. The failure also stops the workflow."""
    args = read_args(sys.argv)
    try:
        work(args)
    except Exception as error:
        traceback.print_exc()
        if args.get("slack_webhook_url"):
            text = f":x: InsightFlow {name} job failed ({type(error).__name__}). Reports keep the last good data."
            request = urllib.request.Request(
                args["slack_webhook_url"],
                data=json.dumps({"text": text}).encode(),
                headers={"content-type": "application/json"},
            )
            try:
                urllib.request.urlopen(request, timeout=10).close()
            except Exception as slack_error:
                print(f"Slack message failed: {type(slack_error).__name__}")
        raise
