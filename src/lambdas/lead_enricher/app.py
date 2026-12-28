"""Runs 10 minutes after a new lead is stored: adds the owner, saves it, alerts Slack.

Reads   crm/source/crm_event_{lead_id}.json and the public lead owner file
Writes  crm/target/crm_enriched_{lead_id}.json, then crm/notified/{lead_id}.json

If the owner file is not there yet, the message goes back to the queue and is tried
again every 5 minutes. After GIVE_UP_AFTER tries the alert goes out without an owner.
"""

import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

s3 = boto3.client("s3")

BUCKET = os.environ.get("BRONZE_BUCKET", "")
OWNER_URL = os.environ.get("OWNER_BASE_URL", "https://dea-lead-owner.s3.us-east-1.amazonaws.com")
GIVE_UP_AFTER = int(os.environ.get("GIVE_UP_AFTER", "5"))
FUNNEL_FIELD = "custom.cf_am3UgCUhyM5iNDtAPL84enDjUrZx1JsyVZ9uD9TbYwG"
LEAD_ID = re.compile(r"^lead_[A-Za-z0-9]+$")


class OwnerNotReady(Exception):
    pass


def now():
    return datetime.now(timezone.utc).isoformat()


def read_owner(lead_id):
    """Returns the owner record, or None while the file does not exist."""
    try:
        with urllib.request.urlopen(f"{OWNER_URL}/{lead_id}.json", timeout=10) as response:
            owner = json.loads(response.read())
    except urllib.error.HTTPError as error:
        if error.code in (403, 404):  # S3 answers 403 for a missing file in a public bucket
            return None
        raise
    if owner.get("lead_id") != lead_id:
        raise ValueError(f"owner file for {lead_id} holds a different lead_id")
    return owner


def merge(event, owner):
    lead, owner = event.get("data") or {}, owner or {}
    return {
        "lead_id": event["lead_id"],
        "display_name": lead.get("display_name"),
        "date_created": lead.get("date_created"),
        "status_label": lead.get("status_label"),
        "lead_email": owner.get("lead_email"),
        "lead_owner": owner.get("lead_owner"),
        "funnel": owner.get("funnel") or lead.get(FUNNEL_FIELD),
        "owner_found": bool(owner),
        "event_id": event.get("id"),
        "enriched_at": now(),
    }


def slack_text(lead):
    def show(value, missing="not available"):
        text = str(value) if value else missing
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    return "\n".join(
        [
            "*New Lead Alert*",
            f"*Name:* {show(lead['display_name'])}",
            f"*Lead ID:* {show(lead['lead_id'])}",
            f"*Created Date:* {show(lead['date_created'])}",
            f"*Label:* {show(lead['status_label'])}",
            f"*Email:* {show(lead['lead_email'])}",
            f"*Lead Owner:* {show(lead['lead_owner'], 'unassigned')}",
            f"*Funnel:* {show(lead['funnel'])}",
        ]
    )


def send_slack(text):
    request = urllib.request.Request(
        os.environ["SLACK_WEBHOOK_URL"],
        data=json.dumps({"text": text}).encode(),
        headers={"content-type": "application/json"},
    )
    urllib.request.urlopen(request, timeout=10).close()


def exists(key):
    try:
        s3.head_object(Bucket=BUCKET, Key=key)
        return True
    except ClientError as error:
        if error.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def put_json(key, document):
    body = json.dumps(document, separators=(",", ":")).encode()
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json")


def process(source_key, attempt):
    document = json.loads(s3.get_object(Bucket=BUCKET, Key=source_key)["Body"].read())
    event = document["event"]
    lead_id = event["lead_id"]
    if not LEAD_ID.match(lead_id):
        raise ValueError("unexpected lead_id format")

    marker = f"crm/notified/{lead_id}.json"
    if exists(marker):
        print(f"{lead_id}: already notified, skipping")
        return

    owner = read_owner(lead_id)
    if owner is None and attempt < GIVE_UP_AFTER:
        raise OwnerNotReady(f"{lead_id}: no owner file yet (try {attempt})")

    lead = merge(event, owner)
    put_json(f"crm/target/crm_enriched_{lead_id}.json", lead)
    send_slack(slack_text(lead))
    put_json(marker, {"lead_id": lead_id, "notified_at": now()})
    print(f"{lead_id}: enriched and notified, owner_found={lead['owner_found']}")


def handler(event, _context):
    """Only the messages that failed go back to the queue."""
    failed = []
    for message in event.get("Records", []):
        try:
            attempt = int(message.get("attributes", {}).get("ApproximateReceiveCount", 1))
            for record in json.loads(message["body"]).get("Records", []):
                process(urllib.parse.unquote_plus(record["s3"]["object"]["key"]), attempt)
        except Exception as error:
            print(f"will retry: {type(error).__name__}: {error}")
            failed.append({"itemIdentifier": message["messageId"]})
    return {"batchItemFailures": failed}
