"""Glue job 1 (Python shell): Wistia API and ad spend files -> S3 bronze.

Wistia    media details, stats per day, viewing events (paged), identified visitors
Ad spend  every daily file listed in file_index.json that is not stored yet
Checks    looks up owners that were missing, reports leads stuck in the dead-letter queue

The last Wistia date that was loaded is kept in _state/wistia.json. It moves forward only
after everything is saved, so a failed run is simply repeated.
"""

import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone

import boto3

WISTIA_URL = "https://api.wistia.com/modern"
WISTIA_VERSION = "2026-11"
SPEND_URL = "https://dea-data-bucket.s3.us-east-1.amazonaws.com/calendly_spend_data"
OWNER_URL = "https://dea-lead-owner.s3.us-east-1.amazonaws.com"
SPEND_FILE = re.compile(r"^spend_data_\d{4}-\d{2}-\d{2}\.json$")
STATE_KEY = "_state/wistia.json"
PAGE_SIZE = 100
FIRST_LOAD_DAYS = 365
OVERLAP_DAYS = 2  # reload the last days in case Wistia adds late events
MAX_VISITOR_PAGES = 300


def read_args(argv):
    """--name value pairs. Glue adds a few of its own, which are ignored."""
    args = {}
    for i, item in enumerate(argv[:-1]):
        if item.startswith("--"):
            args[item[2:]] = argv[i + 1]
    return args


def fetch(url, headers=None, tries=6):
    """GET with retries for rate limits, server errors and network problems."""
    for attempt in range(1, tries + 1):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}), timeout=60) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as error:
            if error.code != 429 and error.code < 500:
                raise
            retry_after = error.headers.get("Retry-After", "") if error.headers else ""
            wait = int(retry_after) if retry_after.isdigit() else 2**attempt
            problem = error
        except (urllib.error.URLError, TimeoutError) as error:
            wait, problem = 2**attempt, error
        if attempt == tries:
            raise problem
        time.sleep(min(wait, 90))


def as_list(answer):
    """Lists may arrive bare or wrapped in {"data": [...]}."""
    if isinstance(answer, dict):
        answer = answer.get("data", [])
    if not isinstance(answer, list):
        raise ValueError("expected a list from the API")
    return answer


class Bronze:
    def __init__(self, bucket, s3=None):
        self.bucket, self.s3 = bucket, s3 or boto3.client("s3")

    def put_lines(self, key, records):
        """One JSON object per line, which Spark reads directly."""
        body = "\n".join(json.dumps(r, separators=(",", ":")) for r in records)
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=body.encode(), ContentType="application/json")

    def get(self, key):
        try:
            return json.loads(self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read())
        except self.s3.exceptions.NoSuchKey:
            return None

    def keys(self, prefix):
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        return [item["Key"] for page in pages for item in page.get("Contents", [])]


class Wistia:
    def __init__(self, token):
        self.headers = {
            "Authorization": f"Bearer {token}",
            "X-Wistia-API-Version": WISTIA_VERSION,
            "Accept": "application/json",
        }

    def get(self, path, **params):
        query = f"?{urllib.parse.urlencode(params)}" if params else ""
        return fetch(f"{WISTIA_URL}/{path}{query}", self.headers)

    def pages(self, path, **params):
        page = 1
        while True:
            records = as_list(self.get(path, page=page, per_page=PAGE_SIZE, **params))
            if records:
                yield page, records
            if len(records) < PAGE_SIZE:
                return
            page += 1


def require(records, field, source):
    """Stops the run with a clear message if the API changes a key field."""
    if records and field not in records[0]:
        raise ValueError(f"{source}: '{field}' is missing. Fields received: {sorted(records[0])}")


def ingest_wistia(bronze, wistia, media_ids, today, start_date=""):
    through = today - timedelta(days=1)  # full days only
    state = bronze.get(STATE_KEY) or {}
    if start_date:
        start = date.fromisoformat(start_date)
    elif state.get("through"):
        start = date.fromisoformat(state["through"]) - timedelta(days=OVERLAP_DAYS)
    else:
        start = today - timedelta(days=FIRST_LOAD_DAYS)
    window = {"start_date": start.isoformat(), "end_date": through.isoformat()}
    stamp = {"_fetched_at": datetime.now(timezone.utc).isoformat(), "_snapshot_date": today.isoformat()}
    counts = {"events": 0, "days": 0, "visitors": 0}

    for media_id in media_ids:
        tag = {**stamp, "_media_id": media_id}
        details = wistia.get(f"medias/{media_id}")
        bronze.put_lines(f"wistia/media/{media_id}/{today}.json", [{**details, **tag}])
        stats = wistia.get(f"stats/medias/{media_id}")
        bronze.put_lines(f"wistia/media_stats/{media_id}/{today}.json", [{**stats, **tag}])

        days = as_list(wistia.get(f"stats/medias/{media_id}/by_date", **window))
        require(days, "date", "Wistia stats by date")
        if days:
            bronze.put_lines(f"wistia/by_date/{media_id}/{start}_{through}.json", [{**d, **tag} for d in days])
        counts["days"] += len(days)

        for page, events in wistia.pages("stats/events", media_id=media_id, **window):
            require(events, "event_key", "Wistia events")
            key = f"wistia/events/{media_id}/{start}_{through}/page_{page:05d}.json"
            bronze.put_lines(key, [{**e, **tag} for e in events])
            counts["events"] += len(events)

    # Only visitors who gave an email can be matched to leads and bookings.
    for page, visitors in wistia.pages("stats/visitors", filter="has_email"):
        require(visitors, "visitor_key", "Wistia visitors")
        bronze.put_lines(f"wistia/visitors/{today}/page_{page:05d}.json", [{**v, **stamp} for v in visitors])
        counts["visitors"] += len(visitors)
        if page >= MAX_VISITOR_PAGES:
            print(f"Stopped after {MAX_VISITOR_PAGES} visitor pages")
            break

    bronze.put_lines(STATE_KEY, [{"through": through.isoformat(), "saved_at": stamp["_fetched_at"]}])
    print(f"Wistia {start} to {through}: {counts}")
    return counts


def ingest_spend(bronze):
    names = [n for n in fetch(f"{SPEND_URL}/file_index.json")["files"] if SPEND_FILE.match(n)]
    if not names:
        raise ValueError("file_index.json lists no spend files")
    stored = {key.rsplit("/", 1)[-1] for key in bronze.keys("spend/")}
    newest = max(names)  # read again every day in case it was corrected
    wanted = sorted(n for n in names if n not in stored or n == newest)
    for name in wanted:
        rows = fetch(f"{SPEND_URL}/{name}")
        bronze.put_lines(f"spend/{name}", [{**row, "_source_file": name} for row in rows])
    print(f"Ad spend: {len(wanted)} files, newest {newest}")
    return newest


def fill_missing_owners(bronze):
    """Owners assigned after the alert went out are added here."""
    filled = 0
    for key in bronze.keys("crm/target/"):
        lead = bronze.get(key)
        if not lead or lead.get("owner_found"):
            continue
        try:
            owner = fetch(f"{OWNER_URL}/{lead['lead_id']}.json", tries=2)
        except urllib.error.HTTPError:
            continue
        for field in ("lead_email", "lead_owner", "funnel"):
            lead[field] = owner.get(field) or lead.get(field)
        bronze.put_lines(key, [{**lead, "owner_found": True}])
        filled += 1
    print(f"Late owners added: {filled}")
    return filled


def send_slack(url, text):
    try:
        request = urllib.request.Request(
            url, data=json.dumps({"text": text}).encode(), headers={"content-type": "application/json"}
        )
        urllib.request.urlopen(request, timeout=10).close()
    except Exception as error:
        print(f"Slack message failed: {type(error).__name__}")


def report_stuck_leads(dlq_url, slack_url, sqs=None):
    sqs = sqs or boto3.client("sqs")
    answer = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["ApproximateNumberOfMessages"])
    stuck = int(answer["Attributes"]["ApproximateNumberOfMessages"])
    print(f"Leads in the dead-letter queue: {stuck}")
    if stuck:
        send_slack(slack_url, f":warning: InsightFlow: {stuck} lead(s) are stuck in the dead-letter queue.")
    return stuck


def main():
    args = read_args(sys.argv)
    today = datetime.now(timezone.utc).date()
    bronze = Bronze(args["bronze_bucket"])
    errors = []
    # One failing source does not stop the others from being saved.
    steps = [
        ("Ad spend", lambda: ingest_spend(bronze)),
        (
            "Wistia",
            lambda: ingest_wistia(
                bronze,
                Wistia(args["wistia_token"]),
                args["media_ids"].split(","),
                today,
                args.get("start_date", "").replace("none", ""),
            ),
        ),
        ("Late owners", lambda: fill_missing_owners(bronze)),
        ("Stuck leads", lambda: report_stuck_leads(args["dlq_url"], args["slack_webhook_url"])),
    ]
    for name, step in steps:
        try:
            step()
        except Exception as error:
            print(f"{name} failed: {type(error).__name__}: {error}")
            errors.append(f"{name} ({type(error).__name__})")
    if errors:
        send_slack(args["slack_webhook_url"], f":x: InsightFlow ingest failed: {', '.join(errors)}")
        raise SystemExit(f"Failed: {', '.join(errors)}")


if __name__ == "__main__":
    main()
