"""Glue job 2 (PySpark): bronze JSON -> clean silver tables, one row per business key."""

from jobutil import Publisher, new_spark, read_json, run_job
from pyspark.sql import Window
from pyspark.sql import functions as F

FUNNEL_FIELD = "custom.cf_am3UgCUhyM5iNDtAPL84enDjUrZx1JsyVZ9uD9TbYwG"

CRM_EVENT = f"""event struct<id string, lead_id string, action string, date_created string,
  data struct<display_name string, status_label string, date_created string, `{FUNNEL_FIELD}` string>>"""
CRM_TARGET = "lead_id string, lead_email string, lead_owner string, funnel string, enriched_at string"
CRM_NOTIFIED = "lead_id string, notified_at string"
CALENDLY = """event string, created_at string, payload struct<uri string, email string, name string,
  created_at string, status string, old_invitee string,
  tracking struct<utm_source string, utm_medium string, utm_campaign string>,
  scheduled_event struct<uri string, name string, event_type string, start_time string, end_time string,
    event_memberships array<struct<user string, user_email string, user_name string>>>>"""
SPEND = "date string, channel string, spend double, _source_file string"
STAMP = "_media_id string, _fetched_at string, _snapshot_date string"
MEDIA = f"name string, title string, created string, created_at string, duration double, {STAMP}"
MEDIA_STATS = f"""load_count long, play_count long, play_rate double, hours_watched double,
  engagement double, visitors long, {STAMP}"""
BY_DATE = f"date string, load_count long, play_count long, hours_watched double, {STAMP}"
EVENTS = f"""event_key string, visitor_key string, received_at string, email string, ip string,
  country string, percent_viewed double, {STAMP}"""
VISITORS = """visitor_key string, created_at string, last_active_at string, play_count long,
  visitor_identity struct<name string, email string>, _fetched_at string"""


def last_part(column):
    return F.element_at(F.split(column, "/"), -1)


def clean_email(column):
    return F.nullif(F.lower(F.trim(column)), F.lit(""))


def newest(frame, keys, *order):
    """Keeps one row per key, so files loaded twice change nothing."""
    window = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order])
    present = frame.dropna(subset=keys)
    return present.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn")


def crm_leads(archive, source, target, notified):
    events = archive.unionByName(source).select(
        F.col("event.lead_id").alias("lead_id"),
        F.col("event.date_created").alias("event_time"),
        F.col("event.data.display_name").alias("display_name"),
        F.col("event.data.status_label").alias("status_label"),
        F.to_timestamp("event.data.date_created").alias("created_ts"),
        F.col("event.data").getField(FUNNEL_FIELD).alias("event_funnel"),
    )
    latest = newest(events, ["lead_id"], "event_time")
    owners = newest(target, ["lead_id"], "enriched_at")
    alerts = newest(notified, ["lead_id"], "notified_at")
    return (
        latest.join(owners, "lead_id", "left")
        .join(alerts, "lead_id", "left")
        .select(
            "lead_id",
            "display_name",
            clean_email("lead_email").alias("lead_email"),
            "lead_owner",
            F.coalesce("funnel", "event_funnel").alias("funnel"),
            "status_label",
            "created_ts",
            F.to_timestamp("enriched_at").alias("enriched_ts"),
            F.to_timestamp("notified_at").alias("notified_ts"),
        )
    )


def calendly_events(raw):
    """One row per invitee. A cancellation updates the original booking."""
    rows = raw.select(
        F.col("payload.uri").alias("invitee_uri"),
        last_part(F.col("payload.uri")).alias("booking_id"),
        (F.col("event") == "invitee.canceled").alias("is_canceled"),
        F.col("created_at").alias("event_time"),
        clean_email("payload.email").alias("email"),
        F.col("payload.name").alias("invitee_name"),
        F.to_timestamp("payload.created_at").alias("booking_ts"),
        F.col("payload.old_invitee").isNotNull().alias("is_reschedule"),
        F.nullif(F.lower(F.trim("payload.tracking.utm_source")), F.lit("")).alias("utm_source"),
        F.nullif(F.lower(F.trim("payload.tracking.utm_medium")), F.lit("")).alias("utm_medium"),
        F.nullif(F.trim("payload.tracking.utm_campaign"), F.lit("")).alias("utm_campaign"),
        last_part(F.col("payload.scheduled_event.uri")).alias("meeting_id"),
        F.col("payload.scheduled_event.name").alias("meeting_name"),
        last_part(F.col("payload.scheduled_event.event_type")).alias("event_type_id"),
        F.to_timestamp("payload.scheduled_event.start_time").alias("meeting_start_ts"),
        F.get("payload.scheduled_event.event_memberships", F.lit(0)).alias("host"),
    ).select(
        "*",
        last_part(F.col("host.user")).alias("employee_id"),
        F.col("host.user_name").alias("employee_name"),
        clean_email("host.user_email").alias("employee_email"),
    )
    return newest(rows, ["invitee_uri"], "is_canceled", "event_time").drop("host", "event_time")


def calendly_marketing(raw):
    """Each file repeats up to 30 days. The newest file wins for every date and channel."""
    rows = raw.select(
        F.to_date("date").alias("date"),
        F.lower(F.trim("channel")).alias("channel"),
        F.col("spend").alias("spend_usd"),
        F.col("_source_file").alias("source_file"),
    ).where("spend_usd >= 0")
    return newest(rows, ["date", "channel"], "source_file")


def wistia_media(media, stats):
    details = newest(media, ["_media_id"], "_fetched_at").select(
        F.col("_media_id").alias("media_id"),
        F.coalesce("name", "title").alias("title"),
        F.to_timestamp(F.coalesce("created", "created_at")).alias("created_ts"),
        F.col("duration").alias("duration_seconds"),
    )
    totals = newest(stats, ["_media_id"], "_fetched_at").select(
        F.col("_media_id").alias("media_id"),
        F.to_date("_snapshot_date").alias("snapshot_date"),
        F.col("load_count").alias("total_loads"),
        F.col("play_count").alias("total_plays"),
        "play_rate",
        F.col("hours_watched").alias("total_hours_watched"),
        F.col("engagement").alias("avg_engagement"),
        F.col("visitors").alias("total_visitors"),
    )
    return details.join(totals, "media_id", "left")


def wistia_media_daily(raw):
    rows = raw.select(
        F.to_date("date").alias("date"),
        F.col("_media_id").alias("media_id"),
        F.col("load_count").alias("loads"),
        F.col("play_count").alias("plays"),
        "hours_watched",
        "_fetched_at",
    )
    return newest(rows, ["date", "media_id"], "_fetched_at").drop("_fetched_at")


def wistia_events(raw):
    rows = raw.select(
        "event_key",
        F.col("_media_id").alias("media_id"),
        "visitor_key",
        F.to_timestamp("received_at").alias("received_ts"),
        clean_email("email").alias("email"),
        "ip",
        "country",
        "percent_viewed",
        "_fetched_at",
    )
    rows = newest(rows, ["event_key"], "_fetched_at").drop("_fetched_at")
    # Accept both 0.45 and 45 for "45% watched"; store it as a fraction.
    top = rows.agg(F.max("percent_viewed")).first()[0] or 0
    return rows.withColumn("percent_viewed", F.col("percent_viewed") / (100 if top > 1 else 1))


def wistia_visitors(raw):
    rows = raw.select(
        "visitor_key",
        clean_email("visitor_identity.email").alias("email"),
        F.col("visitor_identity.name").alias("name"),
        "play_count",
        F.to_timestamp("created_at").alias("first_seen_ts"),
        F.to_timestamp("last_active_at").alias("last_active_ts"),
        "_fetched_at",
    )
    return newest(rows, ["visitor_key"], "_fetched_at").drop("_fetched_at")


def build(spark, bronze):
    def read(path, schema):
        return read_json(spark, f"{bronze}/{path}", schema)

    return {
        "crm_leads": crm_leads(
            read("crm/archive/", CRM_EVENT),
            read("crm/source/", CRM_EVENT),
            read("crm/target/", CRM_TARGET),
            read("crm/notified/", CRM_NOTIFIED),
        ),
        "calendly_events": calendly_events(read("calendly/events/", CALENDLY)),
        "calendly_marketing": calendly_marketing(read("spend/", SPEND)),
        "wistia_media": wistia_media(read("wistia/media/", MEDIA), read("wistia/media_stats/", MEDIA_STATS)),
        "wistia_media_daily": wistia_media_daily(read("wistia/by_date/", BY_DATE)),
        "wistia_events": wistia_events(read("wistia/events/", EVENTS)),
        "wistia_visitors": wistia_visitors(read("wistia/visitors/", VISITORS)),
    }


def main(args):
    spark = new_spark("insightflow-silver")
    publisher = Publisher(spark, f"s3://{args['lake_bucket']}/silver", args["silver_db"])
    for name, frame in build(spark, f"s3://{args['bronze_bucket']}").items():
        publisher.save(name, frame)
    publisher.go_live()


if __name__ == "__main__":
    run_job("silver", main)
