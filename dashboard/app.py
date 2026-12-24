import sys
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from citibike import warehouse  # noqa: E402

st.set_page_config(page_title="Citi Bike station audit", layout="wide")


@st.cache_data(ttl=60)
def query(sql: str) -> pd.DataFrame:
    with warehouse.connect() as conn, conn.cursor() as cur:
        cur.execute(sql)
        return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


st.title("How often are Citi Bike stations unusable?")
span = query("select (select min(feed_updated_at) from raw.station_status) a, "
             "(select max(max_observed_at) from analytics.fct_station_hour) b")
st.caption(f"Data from {span.a[0]:%Y-%m-%d %H:%M} to {span.b[0]:%Y-%m-%d %H:%M} (UTC). Polled about once a minute: "
           "outages shorter than that can be missed.")

totals = query("select count(*) episodes, coalesce(sum(duration_seconds),0)/3600.0 hours, "
               "count(*) filter (where duration_seconds >= 14400) long from analytics.fct_unusable_episodes")
a, b, c = st.columns(3)
a.metric("Unusable episodes", f"{int(totals.episodes[0]):,}")
b.metric("Unusable station-hours", f"{float(totals.hours[0]):,.0f}")
c.metric("Episodes of 4 hours or more", f"{int(totals.long[0]):,}")

st.subheader("Worst stations")
st.dataframe(query("select name, region_name, episodes, round(unusable_hours,1) unusable_hours, "
                   "round(median_episode_minutes::numeric,0) typical_minutes, "
                   "round(longest_episode_hours,1) longest_hours, episodes_4h_plus, "
                   "round(empty_hours,1) empty_hours, round(full_hours,1) full_hours, "
                   "round(offline_hours,1) offline_hours, round(100*unusable_share,1) unusable_pct "
                   "from analytics.mart_worst_stations order by unusable_hours desc limit 25"), hide_index=True)

st.subheader("Unusable share by hour of day (New York time)")
by_hour = query("select local_hour, sum(unusable_observations)::float / sum(observations) * 100 as unusable_pct "
                "from analytics.mart_unusable_by_region_hour group by 1 order by 1")
st.bar_chart(by_hour, x="local_hour", y="unusable_pct")

st.subheader("Unusable share by region")
st.bar_chart(query("select region_name, sum(unusable_observations)::float / sum(observations) * 100 as unusable_pct "
                   "from analytics.mart_unusable_by_region_hour group by 1 order by 2 desc"),
             x="region_name", y="unusable_pct")

st.subheader("Contract lens: time a four-hour rule never sees")
lens = query("select sum(hours_in_4h_plus) counted, sum(hours_below_threshold) below from analytics.mart_contract_lens")
st.write(f"In episodes of 4 h or more: **{float(lens.counted[0] or 0):,.0f} h**. "
         f"In shorter episodes: **{float(lens.below[0] or 0):,.0f} h**.")

st.subheader("Feed quality")
quality = query("select sum(snapshots) total, sum(fails_reconciliation) failed "
                "from analytics.mart_data_quality_hourly")
total, failed = int(quality.total[0] or 0), int(quality.failed[0] or 0)
st.metric("Snapshots failing reconciliation", f"{failed / total:.1%}" if total else "no data")
st.dataframe(query("select hour_at, snapshots, fails_reconciliation, stale_reported, sudden_jumps "
                   "from analytics.mart_data_quality_hourly order by hour_at desc limit 48"), hide_index=True)
