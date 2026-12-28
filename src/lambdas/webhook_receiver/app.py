"""Receives Close CRM and Calendly webhooks and stores them as raw JSON in S3.

POST /crm       -> crm/archive/{event_id}.json, and for new leads
                   crm/source/crm_event_{lead_id}.json (this one starts the 10-minute wait)
POST /calendly  -> calendly/events/{invitee_id}__{event}.json

File names come from the event itself, so a resend overwrites the same file.
Any 5xx answer makes Close or Calendly send the event again later.
"""

import base64
import hashlib
import hmac
import json
import os
import re
import urllib.request

import boto3

s3 = boto3.client("s3")

BUCKET = os.environ.get("BRONZE_BUCKET", "")
ID = re.compile(r"^[A-Za-z0-9_-]{1,120}$")


def reply(status, message):
    return {
        "statusCode": status,
        "headers": {"content-type": "application/json"},
        "body": json.dumps({"message": message}),
    }


def valid_close_signature(headers, body, key):
    """Close: HMAC-SHA256 of timestamp + body, using the hex signature key."""
    timestamp = headers.get("close-sig-timestamp", "")
    received = headers.get("close-sig-hash", "")
    try:
        secret = bytes.fromhex(key)
    except ValueError:
        secret = key.encode()
    expected = hmac.new(secret, timestamp.encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected.encode(), received.encode())


def valid_calendly_signature(headers, body, key):
    """Calendly: header is t=<unix>,v1=<hex>; HMAC-SHA256 of '<t>.' + body."""
    pairs = [p.strip().partition("=") for p in headers.get("calendly-webhook-signature", "").split(",")]
    parts = {name: value for name, _, value in pairs}
    signed = parts.get("t", "").encode() + b"." + body
    expected = hmac.new(key.encode(), signed, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected.encode(), parts.get("v1", "").encode())


def put_json(key, document):
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(document, separators=(",", ":")).encode(),
        ContentType="application/json",
    )


def save_crm(document):
    event = document.get("event") or {}
    if event.get("object_type") != "lead":
        return reply(200, "ignored: not a lead event")
    event_id, lead_id = event.get("id", ""), event.get("lead_id", "")
    if not (ID.match(event_id) and ID.match(lead_id)):
        return reply(400, "missing event id or lead id")
    put_json(f"crm/archive/{event_id}.json", document)
    if event.get("action") == "created":
        put_json(f"crm/source/crm_event_{lead_id}.json", document)
    return reply(200, "stored")


def save_calendly(document):
    name = document.get("event", "")
    if name not in ("invitee.created", "invitee.canceled"):
        return reply(200, "ignored: not an invitee event")
    invitee_id = ((document.get("payload") or {}).get("uri") or "").rsplit("/", 1)[-1]
    if not ID.match(invitee_id):
        return reply(400, "missing invitee id")
    put_json(f"calendly/events/{invitee_id}__{name.replace('.', '_')}.json", document)
    return reply(200, "stored")


ROUTES = {
    "/crm": ("CLOSE_SIGNATURE_KEY", valid_close_signature, save_crm),
    "/calendly": ("CALENDLY_SIGNING_KEY", valid_calendly_signature, save_calendly),
}


def tell_slack(text):
    try:
        request = urllib.request.Request(
            os.environ["SLACK_WEBHOOK_URL"],
            data=json.dumps({"text": text}).encode(),
            headers={"content-type": "application/json"},
        )
        urllib.request.urlopen(request, timeout=5).close()
    except Exception as error:  # the webhook answer matters more than this message
        print(f"Slack message failed: {type(error).__name__}")


def handler(event, _context):
    path = event.get("rawPath") or event.get("path") or ""
    route = ROUTES.get(path.rstrip("/"))
    if not route:
        return reply(404, "unknown path")
    key_name, is_valid, save = route

    body = event.get("body") or ""
    body = base64.b64decode(body) if event.get("isBase64Encoded") else body.encode()
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}

    key = os.environ.get(key_name, "")
    if key:
        if not is_valid(headers, body, key):
            print(f"{path}: rejected, bad signature")
            return reply(401, "bad signature")
    elif os.environ.get("ALLOW_UNSIGNED", "false") != "true":
        # Not set up yet. 503 makes the sender keep the event and try again.
        print(f"{path}: {key_name} is not set")
        return reply(503, "not ready")

    try:
        document = json.loads(body)
        if not isinstance(document, dict):
            raise ValueError
    except ValueError:
        return reply(400, "body is not a JSON object")

    try:
        return save(document)
    except Exception as error:
        print(f"{path}: could not store event: {error}")
        tell_slack(f":warning: InsightFlow could not store a {path} event ({type(error).__name__}). It will be resent.")
        return reply(500, "could not store event")
