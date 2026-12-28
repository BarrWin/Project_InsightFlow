-- Reporting views. The gold job creates them in Athena after every run.
-- Bookings are counted once: a reschedule is not a new booking.
-- Statements are separated by semicolons.

-- Daily bookings, spend, leads and plays per channel.
-- in_cpb_window marks the days that have both bookings and spend: from the first
-- booking the webhook received to the last day of spend. CPB uses only those days.
CREATE OR REPLACE VIEW v_channel_daily AS
WITH bookings AS (
  SELECT booking_date AS date, channel_key, COUNT(*) AS bookings
  FROM fact_booking WHERE NOT is_reschedule GROUP BY booking_date, channel_key
), leads AS (
  SELECT created_date AS date, channel_key, COUNT(*) AS leads
  FROM fact_lead GROUP BY created_date, channel_key
), plays AS (
  SELECT d.date AS date, m.channel_key AS channel_key, SUM(d.plays) AS plays, SUM(d.hours_watched) AS hours_watched
  FROM fact_media_daily d JOIN dim_media m ON m.media_key = d.media_key GROUP BY d.date, m.channel_key
), days AS (
  SELECT date, channel_key FROM bookings UNION SELECT date, channel_key FROM leads
  UNION SELECT date, channel_key FROM plays UNION SELECT date, channel_key FROM fact_spend
), cpb_window AS (
  SELECT (SELECT MIN(booking_date) FROM fact_booking) AS first_day, (SELECT MAX(date) FROM fact_spend) AS last_day
)
SELECT days.date AS date, days.channel_key AS channel_key, c.channel_name AS channel_name, c.is_paid AS is_paid,
  COALESCE(b.bookings, 0) AS bookings, COALESCE(s.spend_usd, 0) AS spend_usd,
  COALESCE(l.leads, 0) AS leads, COALESCE(p.plays, 0) AS plays, COALESCE(p.hours_watched, 0) AS hours_watched,
  COALESCE(days.date BETWEEN w.first_day AND w.last_day, FALSE) AS in_cpb_window
FROM days
JOIN dim_channel c ON c.channel_key = days.channel_key
CROSS JOIN cpb_window w
LEFT JOIN bookings b ON b.date = days.date AND b.channel_key = days.channel_key
LEFT JOIN fact_spend s ON s.date = days.date AND s.channel_key = days.channel_key
LEFT JOIN leads l ON l.date = days.date AND l.channel_key = days.channel_key
LEFT JOIN plays p ON p.date = days.date AND p.channel_key = days.channel_key;

-- Bookings by channel and UTM campaign.
CREATE OR REPLACE VIEW v_booking_campaign AS
SELECT b.booking_date AS date, c.channel_name AS channel_name,
  COALESCE(b.utm_campaign, '(no campaign tag)') AS campaign, COUNT(*) AS bookings
FROM fact_booking b JOIN dim_channel c ON c.channel_key = b.channel_key
WHERE NOT b.is_reschedule
GROUP BY b.booking_date, c.channel_name, COALESCE(b.utm_campaign, '(no campaign tag)');

-- When people book, in Eastern time.
CREATE OR REPLACE VIEW v_booking_timeslot AS
SELECT b.booking_date AS date, b.booking_dow AS day_number, b.booking_day AS day_of_week,
  b.booking_hour AS hour_of_day, c.channel_name AS channel_name, COUNT(*) AS bookings
FROM fact_booking b JOIN dim_channel c ON c.channel_key = b.channel_key
WHERE NOT b.is_reschedule
GROUP BY b.booking_date, b.booking_dow, b.booking_day, b.booking_hour, c.channel_name;

-- Meetings per employee per week (canceled meetings left out).
-- Average = total meetings / number of weeks in the data, the same for every employee.
CREATE OR REPLACE VIEW v_meeting_load AS
WITH weekly AS (
  SELECT employee_key, meeting_week, COUNT(DISTINCT meeting_id) AS meetings
  FROM fact_booking WHERE status = 'active' AND employee_key IS NOT NULL GROUP BY employee_key, meeting_week
), weeks AS (
  SELECT COUNT(DISTINCT meeting_week) AS week_count FROM weekly
)
SELECT e.employee_key AS employee_key, e.employee_name AS employee_name, w.meeting_week AS meeting_week,
  w.meetings AS meetings,
  CAST(SUM(w.meetings) OVER (PARTITION BY w.employee_key) AS DOUBLE) / weeks.week_count AS avg_meetings_per_week
FROM weekly w JOIN dim_employee e ON e.employee_key = w.employee_key CROSS JOIN weeks;

-- One row per known person: video, lead and booking dates.
CREATE OR REPLACE VIEW v_customer_journey AS
WITH views AS (
  SELECT person_key, MIN(view_date) AS first_view_date, MAX(percent_viewed) AS max_percent_viewed, COUNT(*) AS views
  FROM fact_video_view WHERE person_key IS NOT NULL GROUP BY person_key
), leads AS (
  SELECT person_key, MIN(created_date) AS lead_date, MAX(funnel) AS funnel, MAX(lead_owner) AS lead_owner
  FROM fact_lead WHERE person_key IS NOT NULL GROUP BY person_key
), bookings AS (
  SELECT person_key, MIN(booking_date) AS booking_date, COUNT(*) AS bookings
  FROM fact_booking WHERE person_key IS NOT NULL AND NOT is_reschedule GROUP BY person_key
)
SELECT p.person_key AS person_key, p.is_viewer AS is_viewer, p.is_lead AS is_lead, p.is_booker AS is_booker,
  v.first_view_date AS first_view_date, v.max_percent_viewed AS max_percent_viewed, v.views AS views,
  l.lead_date AS lead_date, l.funnel AS funnel, l.lead_owner AS lead_owner,
  b.booking_date AS booking_date, b.bookings AS bookings,
  DATE_DIFF('day', v.first_view_date, b.booking_date) AS days_view_to_booking
FROM dim_person p
LEFT JOIN views v ON v.person_key = p.person_key
LEFT JOIN leads l ON l.person_key = p.person_key
LEFT JOIN bookings b ON b.person_key = p.person_key;

-- Minutes from lead creation to the Slack alert.
CREATE OR REPLACE VIEW v_lead_response AS
SELECT l.lead_id AS lead_id, l.display_name AS display_name, l.created_date AS created_date,
  c.channel_name AS channel_name, COALESCE(l.lead_owner, 'Unassigned') AS lead_owner, l.funnel AS funnel,
  l.status_label AS status_label, DATE_DIFF('second', l.created_ts, l.notified_ts) / 60.0 AS minutes_to_alert
FROM fact_lead l JOIN dim_channel c ON c.channel_key = l.channel_key;

-- Daily video performance.
CREATE OR REPLACE VIEW v_media_daily AS
SELECT d.date AS date, m.media_key AS media_key, m.title AS title, c.channel_name AS channel_name,
  d.loads AS loads, d.plays AS plays, d.visitors AS visitors, d.play_rate AS play_rate, d.hours_watched AS hours_watched
FROM fact_media_daily d JOIN dim_media m ON m.media_key = d.media_key JOIN dim_channel c ON c.channel_key = m.channel_key
