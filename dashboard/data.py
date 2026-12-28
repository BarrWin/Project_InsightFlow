"""Reads the reporting views from Athena.

For local testing, set GOLD_FOLDER to a folder that holds the gold tables as parquet.
"""

import os
import time
from pathlib import Path

import pandas as pd
import streamlit as st

GOLD_FOLDER = os.environ.get("GOLD_FOLDER", "")
DATABASE = os.environ.get("ATHENA_DATABASE", "insightflow_gold")
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "insightflow")
NUMBERS = {"tinyint", "smallint", "integer", "bigint", "double", "float", "real", "decimal"}


def _athena(sql):
    import boto3

    athena = boto3.client("athena")
    query = athena.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": DATABASE}, WorkGroup=WORKGROUP
    )["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=query)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            break
        if status["State"] in ("FAILED", "CANCELLED"):
            raise RuntimeError(status.get("StateChangeReason", "Athena query failed"))
        time.sleep(0.4)

    columns, rows = [], []
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=query):
        columns = page["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]
        rows += [[cell.get("VarCharValue") for cell in row["Data"]] for row in page["ResultSet"]["Rows"]]
    frame = pd.DataFrame(rows[1:], columns=[c["Name"] for c in columns])  # the first row is the header
    for column in columns:
        name, kind = column["Name"], column["Type"]
        if kind in NUMBERS:
            frame[name] = pd.to_numeric(frame[name])
        elif kind == "boolean":
            frame[name] = frame[name].map({"true": True, "false": False})
    return frame


def _local(sql):
    import duckdb

    db = duckdb.connect()
    for table in Path(GOLD_FOLDER).iterdir():
        db.execute(f"CREATE VIEW {table.name} AS SELECT * FROM read_parquet('{table}/*.parquet')")
    views = (Path(__file__).resolve().parents[1] / "sql" / "views.sql").read_text()
    db.execute("\n".join(line for line in views.splitlines() if not line.startswith("--")))
    return db.execute(sql).df()


@st.cache_data(ttl=900, show_spinner="Loading data")
def load(view):
    frame = (_local if GOLD_FOLDER else _athena)(f"SELECT * FROM {view}")
    for name in frame.columns:
        if name in ("date", "meeting_week") or name.endswith("_date"):
            frame[name] = pd.to_datetime(frame[name])
    return frame
