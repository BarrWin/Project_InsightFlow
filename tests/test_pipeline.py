"""Ingest -> silver -> gold -> views, run locally on made-up data."""

import json
import urllib.error
from datetime import date
from pathlib import Path

import duckdb
import gold
import ingest
import pytest
import silver
from samples import FACEBOOK, calendly_event, close_event, owner

ROOT = Path(__file__).resolve().parents[1]
TODAY = date(2026, 12, 30)


class FakeWistia(ingest.Wistia):
    def __init__(self, events=250):
        self.events, self.calls = events, []

    def get(self, path, **params):
        self.calls.append((path, params))
        if path == "stats/events":
            first = (params["page"] - 1) * params["per_page"]
            return [
                {
                    "event_key": f"{params['media_id']}-{i}",
                    "visitor_key": f"v{i % 50}",
                    "received_at": "2026-12-27T15:00:00Z",
                    "email": None,
                    "ip": "192.0.2.1",
                    "country": "US",
                    "percent_viewed": 0.5,
                }
                for i in range(first, min(first + params["per_page"], self.events))
            ]
        if path == "stats/visitors":
            return [
                {
                    "visitor_key": "v1",
                    "created_at": "2026-12-01T00:00:00Z",
                    "visitor_identity": {"name": "Ana", "email": "ANA@example.com"},
                }
            ]
        if path.endswith("by_date"):
            return [{"date": "2026-12-27", "load_count": 500, "play_count": 250, "hours_watched": 12.5}]
        if path.startswith("stats/"):
            return {
                "load_count": 500,
                "play_count": 250,
                "play_rate": 0.5,
                "hours_watched": 12.5,
                "engagement": 0.4,
                "visitors": 50,
            }
        title = "Facebook VSL" if path.endswith("m1") else "YouTube VSL"
        return {"name": title, "created": "2026-01-01T00:00:00+00:00", "duration": 600.0}


def fake_fetch(url, headers=None, tries=6):
    name = url.rsplit("/", 1)[-1]
    if name == "file_index.json":
        return {"files": ["spend_data_2026-12-28.json", "spend_data_2026-12-29.json", "../bad.json"]}
    if name.startswith("spend_data"):
        extra = 0 if "28" in name else 10
        return [
            {"date": day, "channel": channel, "spend": 100.0 + extra}
            for day in ("2026-12-27", "2026-12-28")
            for channel in ("facebook_paid_ads", "youtube_paid_ads", "tiktok_paid_ads")
        ]
    if name == "lead_A1.json":
        return owner()
    raise urllib.error.HTTPError(url, 403, "Forbidden", {}, None)


@pytest.fixture
def bronze(bucket, monkeypatch):
    monkeypatch.setattr(ingest, "fetch", fake_fetch)
    return ingest.Bronze("test-bronze", bucket)


def load_events(bronze):
    def put(key, document):
        bronze.put_lines(key, [document])

    put("crm/source/crm_event_lead_A1.json", close_event())
    put("crm/archive/ev_1.json", close_event())
    put(
        "crm/archive/ev_2.json",
        close_event(event_id="ev_2", action="updated", status="Qualified", when="2026-12-28T18:00:00"),
    )
    put(
        "crm/target/crm_enriched_lead_A1.json",
        {"lead_id": "lead_A1", "owner_found": False, "enriched_at": "2026-12-28T15:11:00+00:00"},
    )
    put("crm/notified/lead_A1.json", {"lead_id": "lead_A1", "notified_at": "2026-12-28T15:11:00+00:00"})
    bookings = [
        calendly_event(),
        calendly_event("inv-2", email="b@example.com", event_type=FACEBOOK, meeting="meet-2"),
        calendly_event("inv-2", "invitee.canceled", email="b@example.com", event_type=FACEBOOK, meeting="meet-2"),
        calendly_event(
            "inv-3",
            email="c@example.com",
            event_type="x",
            utm_source="fb",
            meeting="meet-3",
            start="2027-01-06T17:00:00Z",
        ),
        calendly_event("inv-4", email="d@example.com", event_type="x", meeting="meet-4", host="emp-2"),
        calendly_event("inv-5", old_invitee="https://api.calendly.com/x/inv-1", meeting="meet-5"),
        # 11:30 PM Eastern on Dec 28 is Dec 29 in UTC
        calendly_event("inv-6", email="e@example.com", booked="2026-12-29T04:30:00.000000Z", meeting="meet-6"),
    ]
    for item in bookings:
        invitee = item["payload"]["uri"].rsplit("/", 1)[-1]
        put(f"calendly/events/{invitee}__{item['event'].replace('.', '_')}.json", item)


def run(spark, bronze, folder):
    """Copies bronze to disk, then runs silver, gold and the views. Returns a DuckDB connection."""
    for key in bronze.keys(""):
        target = folder / "bronze" / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(bronze.s3.get_object(Bucket=bronze.bucket, Key=key)["Body"].read())
    clean = silver.build(spark, str(folder / "bronze"))
    tables = gold.build(spark, clean)
    gold.check(tables)
    db = duckdb.connect()
    for name, frame in tables.items():
        frame.write.mode("overwrite").parquet(str(folder / name))
        db.execute(f"CREATE TABLE {name} AS SELECT * FROM read_parquet('{folder / name}/*.parquet')")
    for statement in gold.split_views((ROOT / "sql" / "views.sql").read_text()):
        db.execute(statement)
    return db


def test_wistia_reads_every_page_and_moves_the_date_forward(bronze):
    wistia = FakeWistia(events=250)
    counts = ingest.ingest_wistia(bronze, wistia, ["m1"], TODAY)
    assert counts["events"] == 250
    assert [p["page"] for path, p in wistia.calls if path == "stats/events"] == [1, 2, 3]
    assert bronze.get(ingest.STATE_KEY)["through"] == "2026-12-29"

    second = FakeWistia()
    ingest.ingest_wistia(bronze, second, ["m1"], TODAY)
    window = next(p for path, p in second.calls if path == "stats/events")
    assert window["start_date"] == "2026-12-27"


def test_failed_wistia_run_does_not_move_the_date(bronze, monkeypatch):
    wistia = FakeWistia()
    monkeypatch.setattr(wistia, "pages", lambda *a, **k: (_ for _ in ()).throw(OSError("down")))
    with pytest.raises(OSError):
        ingest.ingest_wistia(bronze, wistia, ["m1"], TODAY)
    assert bronze.get(ingest.STATE_KEY) is None


def test_api_change_gives_a_clear_error():
    with pytest.raises(ValueError, match="Fields received"):
        ingest.require([{"key": 1}], "event_key", "Wistia events")


def test_spend_loads_only_new_files(bronze):
    ingest.ingest_spend(bronze)
    assert bronze.keys("spend/") == ["spend/spend_data_2026-12-28.json", "spend/spend_data_2026-12-29.json"]


def test_retry_waits_as_long_as_the_api_asks(monkeypatch):
    waits, answers = [], [urllib.error.HTTPError("u", 429, "", {"Retry-After": "7"}, None), None]

    def urlopen(request, timeout):
        import io

        error = answers.pop(0)
        if error:
            raise error
        return io.BytesIO(b"[]")

    monkeypatch.setattr(ingest.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(ingest.time, "sleep", waits.append)
    assert ingest.fetch("https://example.com") == [] and waits == [7]


def test_full_pipeline(spark, bronze, tmp_path):
    load_events(bronze)
    ingest.ingest_spend(bronze)
    ingest.ingest_wistia(bronze, FakeWistia(), ["m1", "m2"], TODAY)
    assert ingest.fill_missing_owners(bronze) == 1
    db = run(spark, bronze, tmp_path)

    lead = db.execute("SELECT status_label, lead_owner, channel_key FROM fact_lead").fetchall()
    assert lead == [("Qualified", "Omar Owner", "youtube_paid_ads")]
    assert db.execute("SELECT minutes_to_alert FROM v_lead_response").fetchone()[0] == pytest.approx(11, abs=0.02)

    rows = db.execute("SELECT booking_id, channel_key, status FROM fact_booking ORDER BY 1").fetchall()
    assert rows == [
        ("inv-1", "youtube_paid_ads", "active"),
        ("inv-2", "facebook_paid_ads", "canceled"),
        ("inv-3", "facebook_paid_ads", "active"),
        ("inv-4", "other", "active"),
        ("inv-5", "youtube_paid_ads", "active"),
        ("inv-6", "youtube_paid_ads", "active"),
    ]
    assert db.execute("SELECT booking_date, booking_hour FROM fact_booking WHERE booking_id='inv-6'").fetchone() == (
        date(2026, 12, 28),
        23,
    )

    # Newest spend file wins, and spend from before the first booking stays out of CPB.
    cpb = db.execute(
        "SELECT channel_key, SUM(spend_usd), SUM(bookings) FROM v_channel_daily WHERE in_cpb_window GROUP BY 1 ORDER BY 1"
    ).fetchall()
    assert cpb == [
        ("facebook_paid_ads", 110.0, 2),
        ("other", 0.0, 1),
        ("tiktok_paid_ads", 110.0, 0),
        ("youtube_paid_ads", 110.0, 2),
    ]

    load = db.execute(
        "SELECT employee_name, SUM(meetings), MAX(avg_meetings_per_week) FROM v_meeting_load GROUP BY 1 ORDER BY 1"
    ).fetchall()
    assert load == [("Host emp-1", 4, 2.0), ("Host emp-2", 1, 0.5)]

    journey = db.execute(
        "SELECT first_view_date, lead_date, booking_date FROM v_customer_journey WHERE is_viewer AND is_lead AND is_booker"
    ).fetchall()
    assert journey == [(date(2026, 12, 27), date(2026, 12, 28), date(2026, 12, 28))]
    assert db.execute("SELECT SUM(plays), MAX(visitors), MAX(play_rate) FROM v_media_daily").fetchone() == (
        500,
        50,
        0.5,
    )


def test_running_twice_gives_the_same_result(spark, bronze, tmp_path):
    load_events(bronze)
    results = []
    for name in ("one", "two"):
        ingest.ingest_spend(bronze)
        ingest.ingest_wistia(bronze, FakeWistia(), ["m1"], TODAY)
        db = run(spark, bronze, tmp_path / name)
        results.append(db.execute("SELECT * FROM v_channel_daily ORDER BY date, channel_key").fetchall())
    assert results[0] == results[1]


def test_works_before_any_webhook_arrives(spark, bronze, tmp_path):
    ingest.ingest_spend(bronze)
    db = run(spark, bronze, tmp_path)
    assert db.execute("SELECT COUNT(*) FROM fact_booking").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM v_channel_daily WHERE in_cpb_window").fetchone()[0] == 0


@pytest.mark.parametrize(
    "text,channel",
    [
        ("YT DE ACADEMY", "youtube_paid_ads"),
        ("fb", "facebook_paid_ads"),
        ("tiktok_ads", "tiktok_paid_ads"),
        ("DE ACADEMY Direct VSL", "other"),
        (None, "other"),
        ("Loyalty", "other"),
    ],
)
def test_channel_names(spark, text, channel):
    frame = spark.createDataFrame([(text,)], "t string")
    assert frame.select(gold.channel_from_text(frame.t)).first()[0] == channel


def test_silver_records_are_json_lines(bronze):
    ingest.ingest_spend(bronze)
    body = bronze.s3.get_object(Bucket="test-bronze", Key="spend/spend_data_2026-12-28.json")["Body"].read()
    assert all(json.loads(line)["_source_file"] for line in body.decode().splitlines())
