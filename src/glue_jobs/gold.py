"""Glue job 3 (PySpark): silver -> gold star schema, then the Athena views in views.sql."""

import time

from jobutil import Publisher, latest_path, new_spark, run_job, split_s3
from pyspark.sql import functions as F

EASTERN = "America/New_York"

# Calendly event types of the three campaigns, from the project brief.
CAMPAIGN_EVENT_TYPES = {
    "79652b8a-1688-4d0b-ba8f-733c70856de4": "facebook_paid_ads",
    "2b5580c2-13e9-4283-8b4d-56401cf31554": "youtube_paid_ads",
    "70022cde-e64f-49a0-9362-a815186005dc": "tiktok_paid_ads",
}
CHANNELS = [
    ("facebook_paid_ads", "Facebook", True),
    ("youtube_paid_ads", "YouTube", True),
    ("tiktok_paid_ads", "TikTok", True),
    ("other", "Other / organic", False),
]
SILVER = [
    "crm_leads",
    "calendly_events",
    "calendly_marketing",
    "wistia_media",
    "wistia_media_daily",
    "wistia_events",
    "wistia_visitors",
]


def channel_from_text(column):
    """Finds the platform in a UTM source, funnel name or video title."""
    text = F.lower(F.coalesce(column, F.lit("")))
    return (
        F.when(text.rlike(r"facebook|instagram|(^|[^a-z])(fb|ig|meta)([^a-z]|$)"), "facebook_paid_ads")
        .when(text.rlike(r"youtube|(^|[^a-z])yt([^a-z]|$)"), "youtube_paid_ads")
        .when(text.rlike(r"tiktok|(^|[^a-z])tt([^a-z]|$)"), "tiktok_paid_ads")
        .otherwise("other")
    )


def person_key(email):
    return F.when(email.isNotNull(), F.sha2(email, 256))


def parse_media_channels(text):
    """'8hun...=facebook_paid_ads,9k4t...=youtube_paid_ads' overrides the video title."""
    pairs = [p.split("=") for p in (text or "").split(",") if "=" in p]
    return {media.strip(): channel.strip() for media, channel in pairs}


def lookup(mapping, column):
    result = F.lit(None).cast("string")
    for key, value in mapping.items():
        result = F.when(column == key, value).otherwise(result)
    return result


def dim_channel(spark):
    events = {channel: event_type for event_type, channel in CAMPAIGN_EVENT_TYPES.items()}
    rows = [(key, label, paid, events.get(key)) for key, label, paid in CHANNELS]
    return spark.createDataFrame(
        rows, "channel_key string, channel_name string, is_paid boolean, calendly_event_type string"
    )


def dim_employee(bookings):
    return (
        bookings.where("employee_id is not null")
        .groupBy(F.col("employee_id").alias("employee_key"))
        .agg(F.max("employee_name").alias("employee_name"), F.max("employee_email").alias("employee_email"))
    )


def dim_media(media, media_channels):
    return media.select(
        F.col("media_id").alias("media_key"),
        "title",
        F.coalesce(lookup(media_channels, F.col("media_id")), channel_from_text(F.col("title"))).alias("channel_key"),
        *[c for c in media.columns if c not in ("media_id", "title")],
    )


def dim_person(leads, bookings, events, visitors):
    """One row per email, across all three systems."""
    seen = [
        leads.select(
            F.col("lead_email").alias("email"),
            F.col("display_name").alias("name"),
            F.col("created_ts").alias("ts"),
            F.lit("lead").alias("role"),
        ),
        bookings.select(
            "email", F.col("invitee_name").alias("name"), F.col("booking_ts").alias("ts"), F.lit("booker").alias("role")
        ),
        events.select(
            "email",
            F.lit(None).cast("string").alias("name"),
            F.col("received_ts").alias("ts"),
            F.lit("viewer").alias("role"),
        ),
        visitors.select("email", "name", F.col("first_seen_ts").alias("ts"), F.lit("viewer").alias("role")),
    ]
    people = seen[0].unionByName(seen[1]).unionByName(seen[2]).unionByName(seen[3])
    return (
        people.where("email is not null")
        .groupBy("email")
        .agg(
            F.max("name").alias("name"),
            F.max(F.col("role") == "lead").alias("is_lead"),
            F.max(F.col("role") == "booker").alias("is_booker"),
            F.max(F.col("role") == "viewer").alias("is_viewer"),
            F.to_date(F.from_utc_timestamp(F.min("ts"), EASTERN)).alias("first_seen_date"),
        )
        .select(person_key(F.col("email")).alias("person_key"), "*")
    )


def fact_booking(bookings):
    """Channel: campaign event type first, then utm_source, otherwise 'other'."""
    local = F.from_utc_timestamp("booking_ts", EASTERN)
    meeting = F.from_utc_timestamp("meeting_start_ts", EASTERN)
    return bookings.select(
        "booking_id",
        F.to_date(local).alias("booking_date"),
        F.coalesce(lookup(CAMPAIGN_EVENT_TYPES, F.col("event_type_id")), channel_from_text(F.col("utm_source"))).alias(
            "channel_key"
        ),
        F.col("employee_id").alias("employee_key"),
        person_key(F.col("email")).alias("person_key"),
        "booking_ts",
        F.hour(local).alias("booking_hour"),
        (F.weekday(local) + 1).alias("booking_dow"),
        F.date_format(local, "EEEE").alias("booking_day"),
        F.to_date(F.date_trunc("week", local)).alias("booking_week"),
        "meeting_id",
        "meeting_name",
        "meeting_start_ts",
        F.to_date(F.date_trunc("week", meeting)).alias("meeting_week"),
        F.when(F.col("is_canceled"), "canceled").otherwise("active").alias("status"),
        "is_reschedule",
        "utm_source",
        "utm_medium",
        "utm_campaign",
    )


def fact_spend(marketing):
    return marketing.select("date", F.col("channel").alias("channel_key"), "spend_usd", "source_file")


def fact_media_daily(daily, events):
    viewers = events.groupBy(F.to_date("received_ts").alias("date"), "media_id").agg(
        F.countDistinct("visitor_key").alias("visitors")
    )
    return daily.join(viewers, ["date", "media_id"], "left").select(
        "date",
        F.col("media_id").alias("media_key"),
        "loads",
        "plays",
        F.coalesce("visitors", F.lit(0)).alias("visitors"),
        F.when(F.col("loads") > 0, F.col("plays") / F.col("loads")).alias("play_rate"),
        "hours_watched",
    )


def fact_video_view(events, visitors):
    """The email comes from the event, or from the visitor once they are identified."""
    known = visitors.select("visitor_key", F.col("email").alias("visitor_email"))
    return events.join(known, "visitor_key", "left").select(
        "event_key",
        F.to_date(F.from_utc_timestamp("received_ts", EASTERN)).alias("view_date"),
        "received_ts",
        F.col("media_id").alias("media_key"),
        "visitor_key",
        person_key(F.coalesce("email", "visitor_email")).alias("person_key"),
        "percent_viewed",
        "country",
    )


def fact_lead(leads):
    return leads.select(
        "lead_id",
        F.to_date(F.from_utc_timestamp("created_ts", EASTERN)).alias("created_date"),
        channel_from_text(F.col("funnel")).alias("channel_key"),
        person_key(F.col("lead_email")).alias("person_key"),
        "display_name",
        "lead_owner",
        "funnel",
        "status_label",
        "created_ts",
        "enriched_ts",
        "notified_ts",
    )


def build(spark, silver, media_channels=None):
    leads, bookings = silver["crm_leads"], silver["calendly_events"]
    events, visitors = silver["wistia_events"], silver["wistia_visitors"]
    return {
        "dim_channel": dim_channel(spark),
        "dim_employee": dim_employee(bookings),
        "dim_media": dim_media(silver["wistia_media"], media_channels or {}),
        "dim_person": dim_person(leads, bookings, events, visitors),
        "fact_booking": fact_booking(bookings),
        "fact_spend": fact_spend(silver["calendly_marketing"]),
        "fact_media_daily": fact_media_daily(silver["wistia_media_daily"], events),
        "fact_video_view": fact_video_view(events, visitors),
        "fact_lead": fact_lead(leads),
    }


def check(gold):
    """Stops the run before publishing if a key is repeated."""
    keys = {
        "fact_booking": ["booking_id"],
        "fact_spend": ["date", "channel_key"],
        "fact_media_daily": ["date", "media_key"],
        "fact_video_view": ["event_key"],
        "fact_lead": ["lead_id"],
        "dim_person": ["person_key"],
    }
    for name, columns in keys.items():
        if gold[name].groupBy(*columns).count().where("count > 1").limit(1).count():
            raise ValueError(f"{name}: repeated key {columns}")


def split_views(text):
    lines = [line for line in text.splitlines() if not line.strip().startswith("--")]
    return [part.strip() for part in "\n".join(lines).split(";") if part.strip()]


def run_athena(statement, database, workgroup):
    import boto3

    athena = boto3.client("athena")
    query = athena.start_query_execution(
        QueryString=statement, QueryExecutionContext={"Database": database}, WorkGroup=workgroup
    )["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=query)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            return
        if status["State"] in ("FAILED", "CANCELLED"):
            raise RuntimeError(f"Athena: {status.get('StateChangeReason')}")
        time.sleep(1)


def main(args):
    import boto3

    spark, glue = new_spark("insightflow-gold"), boto3.client("glue")
    silver = {t: spark.read.parquet(latest_path(glue, args["silver_db"], t)) for t in SILVER}
    media_channels = parse_media_channels(args.get("media_channels", ""))
    publisher = Publisher(spark, f"s3://{args['lake_bucket']}/gold", args["gold_db"])
    tables = build(spark, silver, media_channels)
    check({name: publisher.save(name, frame) for name, frame in tables.items()})
    publisher.go_live()

    bucket, key = split_s3(args["views_sql"])
    text = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read().decode()
    for statement in split_views(text):
        run_athena(statement, args["gold_db"], args["workgroup"])
    print("Views updated")


if __name__ == "__main__":
    run_job("gold", main)
