"""Starts the daily workflow, waits for it, then checks the tables and webhooks.

With --status it starts nothing: it lists recent runs and reports on the latest one.

Prints only job status and row counts, because logs of a public repo are public.
"""

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo

WORKFLOW = "insightflow-daily"
TABLES = [
    "fact_spend",
    "fact_media_daily",
    "fact_video_view",
    "dim_media",
    "dim_person",
    "fact_lead",
    "fact_booking",
    "v_channel_daily",
    "v_media_daily",
    "v_booking_campaign",
    "v_booking_timeslot",
    "v_meeting_load",
    "v_customer_journey",
    "v_lead_response",
]


def aws(*command):
    result = subprocess.run(["aws", *command, "--output", "json"], capture_output=True, text=True)
    if result.returncode:
        raise SystemExit(f"aws {command[0]} {command[1]} failed: {result.stderr.strip()[:300]}")
    return json.loads(result.stdout) if result.stdout.strip() else {}


def run_workflow():
    run_id = aws("glue", "start-workflow-run", "--name", WORKFLOW)["RunId"]
    while True:
        time.sleep(20)
        run = aws("glue", "get-workflow-run", "--name", WORKFLOW, "--run-id", run_id, "--include-graph")["Run"]
        if run["Status"] != "RUNNING":
            break
    return report(run)


def eastern(stamp):
    return datetime.fromisoformat(stamp).astimezone(ZoneInfo("America/New_York")).strftime("%a %b %d %I:%M %p")


def latest_run():
    """Lists the recent runs and returns the newest one with its job details."""
    runs = aws("glue", "get-workflow-runs", "--name", WORKFLOW, "--max-results", "10")["Runs"]
    runs.sort(key=lambda run: datetime.fromisoformat(run["StartedOn"]), reverse=True)
    if not runs:
        raise SystemExit("The workflow has never run")
    for run in runs:
        jobs = run.get("Statistics", {})
        print(
            f"run {eastern(run['StartedOn'])} Eastern: {run['Status']}, "
            f"{jobs.get('SucceededActions', 0)} of {jobs.get('TotalActions', 0)} jobs succeeded"
        )
    return aws(
        "glue", "get-workflow-run", "--name", WORKFLOW, "--run-id", runs[0]["WorkflowRunId"], "--include-graph"
    )["Run"]


def report(run):
    ok = True
    done = {}
    for node in run["Graph"]["Nodes"]:
        for job in node.get("JobDetails", {}).get("JobRuns", []):
            done.setdefault(job["JobName"], []).append(job)
    for name in ("insightflow-1-ingest", "insightflow-2-silver", "insightflow-3-gold"):
        attempts = sorted(done.get(name, []), key=lambda job: job.get("Attempt", 0))
        state = attempts[-1]["JobRunState"] if attempts else "DID NOT RUN"
        print(
            f"{name}: {state}, {sum(a.get('ExecutionTime', 0) for a in attempts)} seconds, {len(attempts)} attempt(s)"
        )
        if attempts and name == "insightflow-1-ingest":
            print("\n".join("    " + line for line in ingest_messages(attempts[-1]["Id"])))
        if state != "SUCCEEDED":
            ok = False
            if attempts:
                print("   ", attempts[-1].get("ErrorMessage", "")[:300])
    return ok


def ingest_messages(run_id):
    """The job's own progress lines. They hold counts and error types, never data."""
    events = aws(
        "logs", "get-log-events", "--log-group-name", "/aws-glue/python-jobs/output", "--log-stream-name", run_id
    )
    lines = [line for event in events["events"] for line in event["message"].splitlines()]
    return [
        line[:300]
        for line in lines
        if line.startswith(("Ad spend", "Wistia", "Late owners", "Stuck leads", "Leads in"))
    ]


def count(table):
    query = aws(
        "athena", "start-query-execution", "--work-group", "insightflow",
        "--query-execution-context", "Database=insightflow_gold", "--query-string", f"SELECT COUNT(*) FROM {table}",
    )["QueryExecutionId"]  # fmt: skip
    while True:
        status = aws("athena", "get-query-execution", "--query-execution-id", query)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            rows = aws("athena", "get-query-results", "--query-execution-id", query)["ResultSet"]["Rows"]
            return rows[1]["Data"][0]["VarCharValue"]
        if status["State"] in ("FAILED", "CANCELLED"):
            return "ERROR " + status.get("StateChangeReason", "")[:200]
        time.sleep(1)


def webhook_status(url):
    """Send an empty unsigned request and return the status code."""
    request = urllib.request.Request(url, data=b"{}", headers={"content-type": "application/json"})
    try:
        return urllib.request.urlopen(request, timeout=20).status
    except urllib.error.HTTPError as error:
        return error.code


def main():
    ok = report(latest_run()) if "--status" in sys.argv else run_workflow()
    if ok:
        for table in TABLES:
            rows = count(table)
            print(f"{table}: {rows}")
            ok = ok and not rows.startswith("ERROR")
    stack = aws("cloudformation", "describe-stacks", "--stack-name", "insightflow")["Stacks"][0]
    allow_unsigned = any(
        p["ParameterKey"] == "AllowUnsignedWebhooks" and p["ParameterValue"] == "true" for p in stack["Parameters"]
    )
    for output in stack["Outputs"]:
        if output["OutputKey"].endswith("WebhookUrl"):
            code = webhook_status(output["OutputValue"])
            print(f"{output['OutputKey']} unsigned request: {code}")
            # Calendly may answer 200 when the stack is set to accept unsigned requests
            unsigned_ok = output["OutputKey"] == "CalendlyWebhookUrl" and allow_unsigned
            ok = ok and code in ((200,) if unsigned_ok else (401, 503))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
