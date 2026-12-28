"""InsightFlow dashboard: Calendly, Wistia, Close and ad spend in one place."""

import altair as alt
import pandas as pd
import streamlit as st
from data import GOLD_FOLDER, load

# One fixed color per channel, so filters never change what a color means.
CHANNELS = {"Facebook": "#257de0", "YouTube": "#f47230", "TikTok": "#00b894", "Other / organic": "#8a8f98"}
BLUE = "#257de0"
BLUES = ["#eaf3fe", "#9dc8f7", "#338ced", "#0e3d7e"]
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
DAY_COLORS = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2"]

st.set_page_config(page_title="InsightFlow", layout="wide")
st.title("InsightFlow")
st.caption("Marketing, video, bookings and leads in one view. Data refreshes daily at 7:00 AM EST. Times are Eastern.")
if GOLD_FOLDER:
    st.warning("Local test data, not real results.")

channel_color = alt.Color(
    "channel_name:N", title=None, legend=alt.Legend(orient="top"),
    scale=alt.Scale(domain=list(CHANNELS), range=list(CHANNELS.values())),
)  # fmt: skip


def show(chart, height=300):
    st.altair_chart(
        chart.properties(height=height)
        .configure_view(strokeWidth=0)
        .configure_axis(gridColor="#ececec", domainColor="#c8c8c8"),
        width="stretch",
    )


def empty(frame, message):
    if frame.empty:
        st.info(message)
    return frame.empty


def money(value):
    return "n/a" if pd.isna(value) else f"${value:,.2f}"


def lines(frame, column, title, tooltip_title):
    return (
        alt.Chart(frame)
        .mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=45))
        .encode(
            x=alt.X("date:T", title=None, axis=alt.Axis(format="%b %d", tickMinStep=86400000)),
            y=alt.Y(f"{column}:Q", title=title, axis=alt.Axis(tickMinStep=1)),
            color=channel_color,
            tooltip=[
                alt.Tooltip("date:T", title="Date", format="%b %d, %Y"),
                alt.Tooltip("channel_name:N", title="Channel"),
                alt.Tooltip(f"{column}:Q", title=tooltip_title, format=","),
            ],
        )
    )


def bars(frame, label, value, value_title, order=None, colors=None, fmt=",.0f"):
    """Horizontal bars with the value written at the end."""
    ranked = order if isinstance(order, list) else list(frame.sort_values(value, ascending=order == "x")[label])
    base = alt.Chart(frame).encode(
        y=alt.Y(
            f"{label}:N",
            title=None,
            sort=ranked,
            scale=alt.Scale(paddingInner=0.35, paddingOuter=0.2),
            axis=alt.Axis(labelLimit=260),
        ),
        x=alt.X(f"{value}:Q", title=value_title, axis=alt.Axis(tickCount=6)),
        tooltip=[alt.Tooltip(f"{label}:N", title="Name"), alt.Tooltip(f"{value}:Q", title=value_title, format=fmt)],
    )
    color = (
        alt.Color(f"{label}:N", legend=None, scale=alt.Scale(domain=list(colors), range=list(colors.values())))
        if colors
        else alt.value(BLUE)
    )
    marks = base.mark_bar(cornerRadiusEnd=4).encode(color=color)
    return marks + base.mark_text(align="left", dx=6, color="#191919").encode(text=alt.Text(f"{value}:Q", format=fmt))


try:
    daily = load("v_channel_daily")
    campaigns = load("v_booking_campaign")
    slots = load("v_booking_timeslot")
    meetings = load("v_meeting_load")
    journey = load("v_customer_journey")
    responses = load("v_lead_response")
    media = load("v_media_daily")
except Exception as error:
    st.error("The reporting tables are not ready yet. They appear after the first daily run finishes.")
    st.caption(f"Details: {type(error).__name__}")
    st.stop()

if empty(daily, "No data yet."):
    st.stop()

first, last = daily["date"].min().date(), daily["date"].max().date()
default_start = max(first, last - pd.Timedelta(days=29))
with st.sidebar:
    st.header("Filters")
    picked = st.date_input("Dates", (default_start, last), min_value=first, max_value=last)
    chosen = st.multiselect("Channels", list(CHANNELS), default=list(CHANNELS))
start, end = picked if len(picked) == 2 else (picked[0], picked[0])


def filtered(frame, column="date"):
    result = frame[frame[column].between(pd.Timestamp(start), pd.Timestamp(end))]
    return result[result["channel_name"].isin(chosen)] if "channel_name" in result else result


day = filtered(daily)
booked = day[day["bookings"] > 0]
paid = day[day["is_paid"] & day["in_cpb_window"]]
cpb = paid.groupby("channel_name", as_index=False)[["spend_usd", "bookings"]].sum()
cpb["cpb"] = (cpb["spend_usd"] / cpb["bookings"]).where(cpb["bookings"] > 0)

tabs = st.tabs(["Overview", "Bookings", "Cost per booking", "Time slots", "Meeting load", "Video", "Leads", "Journey"])

with tabs[0]:
    tiles = st.columns(5)
    tiles[0].metric("Calls booked", f"{day['bookings'].sum():,.0f}")
    tiles[1].metric("Ad spend", f"${day['spend_usd'].sum():,.0f}")
    total = cpb["bookings"].sum()
    tiles[2].metric("Average CPB", money(cpb["spend_usd"].sum() / total if total else None))
    tiles[3].metric("New leads", f"{day['leads'].sum():,.0f}")
    tiles[4].metric("Video plays", f"{day['plays'].sum():,.0f}")
    st.subheader("From video to booking, by channel")
    st.caption(
        "Same days, same channel. This shows where activity moves together; it does not prove one causes the other."
    )
    totals = day.groupby("channel_name", as_index=False)[["plays", "leads", "bookings", "spend_usd"]].sum()
    left, middle, right = st.columns(3)
    for box, column, title in (
        (left, "plays", "Video plays"),
        (middle, "leads", "New leads"),
        (right, "bookings", "Calls booked"),
    ):
        with box:
            show(bars(totals, "channel_name", column, title, order=list(CHANNELS), colors=CHANNELS), 200)
    st.dataframe(
        totals.rename(
            columns={
                "channel_name": "Channel",
                "plays": "Video plays",
                "leads": "New leads",
                "bookings": "Calls booked",
                "spend_usd": "Ad spend",
            }
        ),
        hide_index=True,
        column_config={"Ad spend": st.column_config.NumberColumn(format="dollar")},
    )

with tabs[1]:
    st.subheader("Daily calls booked by source")
    if not empty(booked, "No bookings in this period. They appear once the Calendly webhook is live."):
        first_booking = booked["date"].min()
        calendar = pd.MultiIndex.from_product(
            [pd.date_range(first_booking, end), sorted(booked["channel_name"].unique())], names=["date", "channel_name"]
        )
        trend = booked.set_index(["date", "channel_name"])["bookings"].reindex(calendar, fill_value=0).reset_index()
        view = st.radio("Group by", ["Day", "Week"], horizontal=True)
        if view == "Week":
            trend["date"] = trend["date"].dt.to_period("W").dt.start_time
            trend = trend.groupby(["date", "channel_name"], as_index=False)["bookings"].sum()
        show(lines(trend, "bookings", "Calls booked", "Bookings"))
        st.subheader("Cumulative bookings")
        trend["total"] = trend.groupby("channel_name")["bookings"].cumsum()
        show(
            alt.Chart(trend)
            .mark_area(opacity=0.85, stroke="#ffffff", strokeWidth=2)
            .encode(
                x=alt.X("date:T", title=None, axis=alt.Axis(format="%b %d", tickMinStep=86400000)),
                y=alt.Y("total:Q", title="Bookings so far", stack=True),
                color=channel_color,
                tooltip=[
                    alt.Tooltip("date:T", title="Date"),
                    alt.Tooltip("channel_name:N", title="Channel"),
                    alt.Tooltip("total:Q", title="Total"),
                ],
            )
        )
        st.subheader("Daily comparison")
        table = booked.pivot_table(index="date", columns="channel_name", values="bookings", aggfunc="sum", fill_value=0)
        table.index = table.index.strftime("%Y-%m-%d")
        st.dataframe(table.rename_axis("Date").sort_index(ascending=False))

with tabs[2]:
    window = daily.loc[daily["in_cpb_window"], "date"]
    st.subheader("Cost per booking (CPB) by channel")
    if window.empty:
        st.info("CPB needs at least one day with both bookings and ad spend. Spend arrives one day later.")
    else:
        st.caption(
            f"CPB = ad spend ÷ calls booked, counting only days with both: {window.min():%b %d} to {window.max():%b %d, %Y}. Spend from before the webhook went live is left out."
        )
        tiles = st.columns(3)
        tiles[0].metric("Bookings from paid channels", f"{cpb['bookings'].sum():,.0f}")
        tiles[1].metric("Spend", money(cpb["spend_usd"].sum()))
        tiles[2].metric("Average CPB", money(cpb["spend_usd"].sum() / total if total else None))
        priced = cpb.dropna(subset=["cpb"])
        left, right = st.columns(2)
        with left:
            st.markdown("**CPB by channel** (lower is better)")
            if not empty(priced, "No paid bookings in this period."):
                show(
                    bars(
                        priced, "channel_name", "cpb", "Cost per booking (USD)", order="x", colors=CHANNELS, fmt="$,.2f"
                    ),
                    200,
                )
        with right:
            st.markdown("**Bookings by source**")
            sources = day.groupby("channel_name", as_index=False)["bookings"].sum()
            show(bars(sources, "channel_name", "bookings", "Calls booked", colors=CHANNELS), 200)
        st.markdown("**Leaderboard** (click a heading to sort)")
        st.dataframe(
            cpb.sort_values(["bookings", "cpb"], ascending=[False, True]).rename(
                columns={"channel_name": "Source", "bookings": "Total bookings", "spend_usd": "Spend", "cpb": "CPB"}
            )[["Source", "Total bookings", "Spend", "CPB"]],
            hide_index=True,
            column_config={
                "Spend": st.column_config.NumberColumn(format="dollar"),
                "CPB": st.column_config.NumberColumn(format="dollar"),
            },
        )
    st.subheader("Bookings by channel and campaign")
    st.caption(
        "Ad spend arrives per channel, not per campaign, so this heatmap shows booking volume. CPB per campaign would be a guess."
    )
    grid = filtered(campaigns).groupby(["channel_name", "campaign"], as_index=False)["bookings"].sum()
    if not empty(grid, "No bookings in this period."):
        base = alt.Chart(grid).encode(
            x=alt.X("campaign:N", title=None, axis=alt.Axis(labelAngle=0)),
            y=alt.Y("channel_name:N", title=None, sort=list(CHANNELS)),
        )
        cells = base.mark_rect(stroke="#ffffff", strokeWidth=2).encode(
            color=alt.Color("bookings:Q", title="Bookings", scale=alt.Scale(range=BLUES)),
            tooltip=[
                alt.Tooltip("channel_name:N", title="Channel"),
                alt.Tooltip("campaign:N", title="Campaign"),
                alt.Tooltip("bookings:Q", title="Bookings"),
            ],
        )
        middle_value = float(grid["bookings"].min() + (grid["bookings"].max() - grid["bookings"].min()) * 0.6)
        labels = base.mark_text().encode(
            text="bookings:Q",
            color=alt.condition(alt.datum.bookings > middle_value, alt.value("#ffffff"), alt.value("#191919")),
        )
        show(cells + labels, 220)

with tabs[3]:
    slot = filtered(slots)
    st.subheader("When people book")
    if not empty(slot, "No bookings in this period."):
        cells = slot.groupby(["day_of_week", "hour_of_day"], as_index=False)["bookings"].sum()
        show(
            alt.Chart(cells)
            .mark_rect(stroke="#ffffff", strokeWidth=2)
            .encode(
                x=alt.X(
                    "hour_of_day:O",
                    title="Hour of day (Eastern)",
                    scale=alt.Scale(domain=list(range(24))),
                    axis=alt.Axis(labelAngle=0),
                ),
                y=alt.Y("day_of_week:N", title=None, scale=alt.Scale(domain=DAYS)),
                color=alt.Color("bookings:Q", title="Bookings", scale=alt.Scale(range=BLUES)),
                tooltip=[
                    alt.Tooltip("day_of_week:N", title="Day"),
                    alt.Tooltip("hour_of_day:O", title="Hour"),
                    alt.Tooltip("bookings:Q", title="Bookings"),
                ],
            )
        )
        left, right = st.columns(2)
        with left:
            st.markdown("**Bookings by hour**")
            hours = slot.groupby(["hour_of_day", "channel_name"], as_index=False)["bookings"].sum()
            show(
                alt.Chart(hours)
                .mark_bar(stroke="#ffffff", strokeWidth=1)
                .encode(
                    x=alt.X(
                        "hour_of_day:O",
                        title="Hour of day (Eastern)",
                        scale=alt.Scale(domain=list(range(24))),
                        axis=alt.Axis(labelAngle=0),
                    ),
                    y=alt.Y("bookings:Q", title="Calls booked", axis=alt.Axis(tickMinStep=1)),
                    color=channel_color,
                    tooltip=[
                        alt.Tooltip("hour_of_day:O", title="Hour"),
                        alt.Tooltip("channel_name:N", title="Channel"),
                        alt.Tooltip("bookings:Q", title="Bookings"),
                    ],
                )
            )
        with right:
            st.markdown("**Bookings by day of week**")
            week = slot.groupby(["day_number", "day_of_week"], as_index=False)["bookings"].sum()
            week["share"] = week["bookings"] / week["bookings"].sum()
            pie = alt.Chart(week).encode(
                theta=alt.Theta("bookings:Q", stack=True),
                order="day_number:O",
                color=alt.Color(
                    "day_of_week:N",
                    title=None,
                    sort=DAYS,
                    scale=alt.Scale(domain=DAYS, range=DAY_COLORS),
                    legend=alt.Legend(orient="right"),
                ),
                tooltip=[
                    alt.Tooltip("day_of_week:N", title="Day"),
                    alt.Tooltip("bookings:Q", title="Bookings"),
                    alt.Tooltip("share:Q", title="Share", format=".0%"),
                ],
            )
            slices = pie.mark_arc(outerRadius=105, stroke="#ffffff", strokeWidth=2)
            show(slices + pie.mark_text(radius=125).encode(text="bookings:Q", color=alt.value("#191919")))

with tabs[4]:
    st.subheader("Meetings per employee")
    st.caption(
        "Average = total meetings ÷ number of weeks in the data. Uses all weeks, including booked future ones. Canceled meetings are left out."
    )
    if not empty(meetings, "No meetings yet."):
        people = meetings.groupby(["employee_key", "employee_name"], as_index=False).agg(
            meetings=("meetings", "sum"), average=("avg_meetings_per_week", "max")
        )
        tiles = st.columns(3)
        tiles[0].metric("Total meetings", f"{people['meetings'].sum():,.0f}")
        tiles[1].metric("Most meetings (one person)", f"{people['meetings'].max():,.0f}")
        tiles[2].metric("Fewest meetings (one person)", f"{people['meetings'].min():,.0f}")
        top = people.nlargest(15, "average")
        show(bars(top, "employee_name", "average", "Average meetings per week", fmt=",.1f"), max(160, 34 * len(top)))
        st.markdown("**Weekly trend**")
        name = st.selectbox("Employee", people.sort_values("meetings", ascending=False)["employee_name"])
        one = meetings[meetings["employee_name"] == name]
        show(
            alt.Chart(one)
            .mark_line(strokeWidth=2, color=BLUE, point=alt.OverlayMarkDef(size=60, color=BLUE))
            .encode(
                x=alt.X("meeting_week:T", title="Week starting", axis=alt.Axis(format="%b %d")),
                y=alt.Y("meetings:Q", title="Meetings", scale=alt.Scale(zero=True), axis=alt.Axis(tickMinStep=1)),
                tooltip=[
                    alt.Tooltip("meeting_week:T", title="Week starting"),
                    alt.Tooltip("meetings:Q", title="Meetings"),
                ],
            ),
            240,
        )

with tabs[5]:
    video = filtered(media)
    st.subheader("Video performance")
    if not empty(video, "No video data in this period."):
        tiles = st.columns(4)
        loads = video["loads"].sum()
        tiles[0].metric("Plays", f"{video['plays'].sum():,.0f}")
        tiles[1].metric("Page loads", f"{loads:,.0f}")
        tiles[2].metric("Play rate", f"{video['plays'].sum() / loads:.0%}" if loads else "n/a")
        tiles[3].metric("Hours watched", f"{video['hours_watched'].sum():,.1f}")
        show(
            alt.Chart(video)
            .mark_line(strokeWidth=2)
            .encode(
                x=alt.X("date:T", title=None, axis=alt.Axis(format="%b %d")),
                y=alt.Y("plays:Q", title="Plays"),
                color=alt.Color(
                    "title:N",
                    title=None,
                    scale=alt.Scale(range=[BLUE, "#f47230", "#00b894"]),
                    legend=alt.Legend(orient="top", labelLimit=420),
                ),
                tooltip=[
                    alt.Tooltip("date:T", title="Date"),
                    alt.Tooltip("title:N", title="Video"),
                    alt.Tooltip("plays:Q", title="Plays"),
                    alt.Tooltip("visitors:Q", title="Visitors"),
                ],
            )
        )
        summary = video.groupby(["title", "channel_name"], as_index=False)[["loads", "plays", "hours_watched"]].sum()
        summary["play_rate"] = summary["plays"] / summary["loads"]
        st.dataframe(
            summary.rename(
                columns={
                    "title": "Video",
                    "channel_name": "Channel",
                    "loads": "Page loads",
                    "plays": "Plays",
                    "hours_watched": "Hours watched",
                    "play_rate": "Play rate",
                }
            ),
            hide_index=True,
            column_config={
                "Play rate": st.column_config.NumberColumn(format="percent"),
                "Hours watched": st.column_config.NumberColumn(format="%.1f"),
            },
        )

with tabs[6]:
    lead = filtered(responses, "created_date")
    st.subheader("New leads and response time")
    if not empty(lead, "No leads in this period. They appear once the Close webhook is live."):
        tiles = st.columns(3)
        tiles[0].metric("New leads", f"{len(lead):,}")
        minutes = lead["minutes_to_alert"].median()
        tiles[1].metric(
            "Median time to alert",
            "n/a" if pd.isna(minutes) else f"{minutes:.0f} min",
            help="Includes the planned 10-minute wait for a lead owner.",
        )
        tiles[2].metric("Leads with an owner", f"{(lead['lead_owner'] != 'Unassigned').mean():.0%}")
        left, right = st.columns(2)
        with left:
            st.markdown("**Leads by owner**")
            owners = lead.groupby("lead_owner", as_index=False).agg(leads=("lead_id", "count")).nlargest(12, "leads")
            show(bars(owners, "lead_owner", "leads", "Leads"), max(160, 34 * len(owners)))
        with right:
            st.markdown("**Leads by funnel**")
            funnels = (
                lead.assign(funnel=lead["funnel"].fillna("Not set"))
                .groupby("funnel", as_index=False)
                .agg(leads=("lead_id", "count"))
                .nlargest(12, "leads")
            )
            show(bars(funnels, "funnel", "leads", "Leads"), max(160, 34 * len(funnels)))

with tabs[7]:
    st.subheader("From viewer to lead to booking")
    st.caption(
        "People matched by email across the three systems. Many video viewers are anonymous, so these numbers are a minimum."
    )
    if not empty(journey, "No identified people yet."):
        stages = pd.DataFrame(
            {
                "stage": ["Identified viewers", "Viewers who became leads", "Viewers who booked", "Leads who booked"],
                "people": [
                    int(journey["is_viewer"].sum()),
                    int((journey["is_viewer"] & journey["is_lead"]).sum()),
                    int((journey["is_viewer"] & journey["is_booker"]).sum()),
                    int((journey["is_lead"] & journey["is_booker"]).sum()),
                ],
            }
        )
        show(bars(stages, "stage", "people", "People", order=list(stages["stage"])), 200)
        both = journey[journey["is_viewer"] & journey["is_booker"]]
        tiles = st.columns(3)
        booker_count = int(journey["is_booker"].sum())
        tiles[0].metric("Bookings matched to a viewer", f"{len(both) / booker_count:.0%}" if booker_count else "n/a")
        watched, gap = both["max_percent_viewed"].median(), both["days_view_to_booking"].median()
        tiles[1].metric("Video watched by bookers (median)", "n/a" if pd.isna(watched) else f"{watched:.0%}")
        tiles[2].metric("Days from first view to booking (median)", "n/a" if pd.isna(gap) else f"{gap:.0f}")
