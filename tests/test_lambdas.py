import base64
import hashlib
import hmac
import io
import json
import urllib.error

import pytest
from conftest import load_lambda
from samples import calendly_event, close_event, owner

CLOSE_KEY = "ab" * 32
CALENDLY_KEY = "calendly-test-key"


@pytest.fixture
def receiver(bucket, monkeypatch):
    monkeypatch.setenv("CLOSE_SIGNATURE_KEY", CLOSE_KEY)
    monkeypatch.setenv("CALENDLY_SIGNING_KEY", CALENDLY_KEY)
    module = load_lambda("webhook_receiver")
    module.s3 = bucket
    return module


@pytest.fixture
def enricher(bucket):
    module = load_lambda("lead_enricher")
    module.s3 = bucket
    return module


def close_request(document, key=CLOSE_KEY):
    body = json.dumps(document)
    signature = hmac.new(bytes.fromhex(key), b"1756970837" + body.encode(), hashlib.sha256).hexdigest()
    return {
        "rawPath": "/crm",
        "headers": {"Close-Sig-Hash": signature, "Close-Sig-Timestamp": "1756970837"},
        "body": body,
    }


def calendly_request(document):
    body = json.dumps(document).encode()
    signature = hmac.new(CALENDLY_KEY.encode(), b"170." + body, hashlib.sha256).hexdigest()
    return {
        "rawPath": "/calendly",
        "headers": {"calendly-webhook-signature": f"t=170,v1={signature}"},
        "body": base64.b64encode(body).decode(),
        "isBase64Encoded": True,
    }


def keys(s3):
    return sorted(item["Key"] for item in s3.list_objects_v2(Bucket="test-bronze").get("Contents", []))


def test_new_lead_is_stored_with_the_required_name(receiver, bucket):
    assert receiver.handler(close_request(close_event()), None)["statusCode"] == 200
    assert keys(bucket) == ["crm/archive/ev_1.json", "crm/source/crm_event_lead_A1.json"]


def test_same_lead_twice_keeps_one_file(receiver, bucket):
    for _ in range(2):
        receiver.handler(close_request(close_event()), None)
    assert len(keys(bucket)) == 2


def test_lead_update_does_not_start_a_new_alert(receiver, bucket):
    receiver.handler(close_request(close_event(event_id="ev_2", action="updated")), None)
    assert keys(bucket) == ["crm/archive/ev_2.json"]


def test_bad_signatures_are_rejected(receiver, bucket):
    assert receiver.handler(close_request(close_event(), key="cd" * 32), None)["statusCode"] == 401
    request = calendly_request(calendly_event())
    request["headers"] = {}
    assert receiver.handler(request, None)["statusCode"] == 401
    assert keys(bucket) == []


def test_missing_key_asks_the_sender_to_retry(receiver, monkeypatch):
    monkeypatch.setenv("CLOSE_SIGNATURE_KEY", "")
    assert receiver.handler(close_request(close_event()), None)["statusCode"] == 503
    monkeypatch.setenv("ALLOW_UNSIGNED", "true")
    assert receiver.handler(close_request(close_event()), None)["statusCode"] == 200


def test_calendly_booking_is_stored(receiver, bucket):
    assert receiver.handler(calendly_request(calendly_event()), None)["statusCode"] == 200
    assert keys(bucket) == ["calendly/events/inv-1__invitee_created.json"]


def test_unsafe_ids_and_bad_bodies_are_refused(receiver, bucket):
    assert receiver.handler(close_request(close_event(lead_id="../x")), None)["statusCode"] == 400
    assert receiver.handler(close_request(["not", "an", "object"]), None)["statusCode"] == 400
    assert receiver.handler({"rawPath": "/other"}, None)["statusCode"] == 404
    assert keys(bucket) == []


def test_storage_failure_returns_500(receiver, monkeypatch):
    sent = []
    monkeypatch.setattr(receiver, "BUCKET", "does-not-exist")
    monkeypatch.setattr(receiver, "tell_slack", sent.append)
    assert receiver.handler(close_request(close_event()), None)["statusCode"] == 500
    assert len(sent) == 1


def queue_event(lead_id="lead_A1", attempt=1):
    record = {"s3": {"object": {"key": f"crm/source/crm_event_{lead_id}.json"}}}
    return {
        "Records": [
            {
                "messageId": "m1",
                "attributes": {"ApproximateReceiveCount": str(attempt)},
                "body": json.dumps({"Records": [record]}),
            }
        ]
    }


@pytest.fixture
def web(enricher, bucket, monkeypatch):
    """Stands in for the owner bucket and Slack."""
    state = {"owner": owner(), "slack": [], "slack_down": False}

    def urlopen(request, timeout):
        if isinstance(request, str):
            if state["owner"] is None:
                raise urllib.error.HTTPError(request, 403, "Forbidden", {}, None)
            return io.BytesIO(json.dumps(state["owner"]).encode())
        if state["slack_down"]:
            raise urllib.error.URLError("down")
        state["slack"].append(json.loads(request.data)["text"])
        return io.BytesIO(b"ok")

    monkeypatch.setattr(enricher.urllib.request, "urlopen", urlopen)
    bucket.put_object(
        Bucket="test-bronze", Key="crm/source/crm_event_lead_A1.json", Body=json.dumps(close_event()).encode()
    )
    return state


def read(s3, key):
    return json.loads(s3.get_object(Bucket="test-bronze", Key=key)["Body"].read())


def test_alert_has_every_required_field(enricher, web, bucket):
    assert enricher.handler(queue_event(), None) == {"batchItemFailures": []}
    text = web["slack"][0]
    for part in [
        "New Lead Alert",
        "Name:* Ana &lt;Test&gt;",
        "lead_A1",
        "2026-12-28",
        "Potential",
        "Ana@Example.com",
        "Omar Owner",
        "YT DE ACADEMY",
    ]:
        assert part in text
    assert read(bucket, "crm/target/crm_enriched_lead_A1.json")["lead_owner"] == "Omar Owner"


def test_second_message_sends_no_second_alert(enricher, web):
    enricher.handler(queue_event(), None)
    enricher.handler(queue_event(), None)
    assert len(web["slack"]) == 1


def test_waits_for_the_owner_then_sends_unassigned(enricher, web):
    web["owner"] = None
    assert enricher.handler(queue_event(attempt=1), None)["batchItemFailures"]
    assert web["slack"] == []
    assert not enricher.handler(queue_event(attempt=5), None)["batchItemFailures"]
    assert "Lead Owner:* unassigned" in web["slack"][0]


def test_slack_outage_is_retried(enricher, web):
    web["slack_down"] = True
    assert enricher.handler(queue_event(), None)["batchItemFailures"]
    web["slack_down"] = False
    enricher.handler(queue_event(attempt=2), None)
    assert len(web["slack"]) == 1


def test_s3_test_event_is_ignored(enricher):
    event = {"Records": [{"messageId": "m", "body": json.dumps({"Event": "s3:TestEvent"})}]}
    assert enricher.handler(event, None) == {"batchItemFailures": []}
