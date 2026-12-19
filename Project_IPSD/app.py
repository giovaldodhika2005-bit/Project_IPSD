import os
import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

st.set_page_config(
    page_title="Time-Windowed Seismic Cloud Platform",
    page_icon="🌍",
    layout="wide",
)

def get_db_url() -> str:
    url = None
    try:
        url = st.secrets.get("SUPABASE_DB_URL")
    except Exception:
        pass
    return url or os.getenv("SUPABASE_DB_URL", "")

DB_URL = get_db_url()
if not DB_URL:
    st.error("`SUPABASE_DB_URL` belum dikonfigurasi di Streamlit Secrets atau environment.")
    st.stop()

def run_query(sql: str) -> pd.DataFrame:
    with psycopg2.connect(DB_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [desc[0] for desc in cur.description]
            rows = cur.fetchall()
    return pd.DataFrame(rows, columns=cols)

@st.cache_data(ttl=300, show_spinner="Memuat data dari Supabase PostgreSQL...")
def load_events() -> pd.DataFrame:
    df = run_query("""
        SELECT
            event_id, event_time_utc, event_date_utc, event_hour_utc,
            day_of_week_utc, latitude, longitude, depth_km, magnitude,
            mag_type, magnitude_tier, depth_zone, place_raw, region_country,
            event_type, tsunami_flag, alert_level, significance, status_review,
            source_url
        FROM earthquake_events
        ORDER BY event_time_utc DESC;
    """)
    if not df.empty:
        df["event_time_utc"] = pd.to_datetime(df["event_time_utc"], utc=True)
        df["event_date_utc"] = pd.to_datetime(df["event_date_utc"]).dt.date
        df["alert_level"] = df["alert_level"].fillna("none").str.lower()
        df["event_type"] = df["event_type"].fillna("unknown")
    return df

@st.cache_data(ttl=300)
def load_audit() -> pd.DataFrame:
    return run_query("""
        SELECT
            run_id, window_start_utc, window_end_utc, raw_count,
            duplicate_overlap_count, clean_count, rejected_count,
            rejection_breakdown, execution_duration_sec, status,
            error_message, started_at_utc, finished_at_utc
        FROM pipeline_run_audit
        ORDER BY started_at_utc DESC;
    """)

@st.cache_data(ttl=300)
def load_quarantine() -> pd.DataFrame:
    return run_query("""
        SELECT
            quarantine_id, run_id, raw_event_id, event_time_utc,
            latitude, longitude, magnitude, depth_km, place_raw,
            rejection_reason, quarantined_at
        FROM earthquake_quarantine
        ORDER BY quarantined_at DESC
        LIMIT 500;
    """)

st.title("Time-Windowed Cloud Data Platform")
st.caption("ETL PySpark (Google Colab) → Supabase PostgreSQL (Session Pooler IPv4) → Streamlit Cloud")

col_refresh, _ = st.columns([1, 6])
with col_refresh:
    if st.button("Refresh Cache DB"):
        st.cache_data.clear()
        st.rerun()

df = load_events()
if df.empty:
    st.warning("Tabel `earthquake_events` masih kosong. Jalankan notebook ETL terlebih dahulu.")
    st.stop()

total_db_count = len(df)

# === SIDEBAR: FILTER INTERAKTIF ===
st.sidebar.header("Filter Analitik (UTC)")

min_date = df["event_date_utc"].min()
max_date = df["event_date_utc"].max()
date_selection = st.sidebar.date_input(
    "Rentang Tanggal UTC",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date,
)
if isinstance(date_selection, tuple) and len(date_selection) == 2:
    start_date, end_date = date_selection
elif isinstance(date_selection, tuple) and len(date_selection) == 1:
    start_date = end_date = date_selection[0]
else:
    start_date = end_date = date_selection

hour_range = st.sidebar.slider("Jam UTC (0–23)", 0, 23, (0, 23))

regions = sorted(df["region_country"].dropna().unique().tolist())
sel_regions = st.sidebar.multiselect("Negara / Wilayah (searchable)", options=regions, default=[])

mag_min_bound = float(df["magnitude"].min())
mag_max_bound = float(df["magnitude"].max())
if mag_min_bound == mag_max_bound:
    mag_max_bound += 0.1
mag_range = st.sidebar.slider(
    "Rentang Magnitudo",
    min_value=mag_min_bound,
    max_value=mag_max_bound,
    value=(mag_min_bound, mag_max_bound),
    step=0.1,
)

mag_tier_order = ["Minor", "Light", "Moderate", "Strong"]
sel_mag_tiers = st.sidebar.multiselect(
    "Kategori Magnitudo",
    options=[t for t in mag_tier_order if t in df["magnitude_tier"].unique()],
    default=[t for t in mag_tier_order if t in df["magnitude_tier"].unique()],
)

depth_min_bound = float(df["depth_km"].min())
depth_max_bound = float(df["depth_km"].max())
if depth_min_bound == depth_max_bound:
    depth_max_bound += 1.0
depth_range = st.sidebar.slider(
    "Rentang Kedalaman (km)",
    min_value=depth_min_bound,
    max_value=depth_max_bound,
    value=(depth_min_bound, depth_max_bound),
    step=1.0,
)

depth_zone_order = ["Shallow", "Intermediate", "Deep"]
sel_depth_zones = st.sidebar.multiselect(
    "Kategori Kedalaman",
    options=[z for z in depth_zone_order if z in df["depth_zone"].unique()],
    default=[z for z in depth_zone_order if z in df["depth_zone"].unique()],
)

st.sidebar.subheader("Filter Risiko Domain")
tsunami_choice = st.sidebar.selectbox(
    "Status Tsunami",
    options=["Semua", "Hanya Tsunami (1)", "Non-Tsunami (0)"],
)
alert_options = sorted(df["alert_level"].unique().tolist())
sel_alerts = st.sidebar.multiselect("Alert Level", options=alert_options, default=alert_options)

type_options = sorted(df["event_type"].unique().tolist())
sel_types = st.sidebar.multiselect("Jenis Event", options=type_options, default=type_options)

# === PENERAPAN FILTER ===
mask = (
    (df["event_date_utc"] >= start_date)
    & (df["event_date_utc"] <= end_date)
    & (df["event_hour_utc"].between(hour_range[0], hour_range[1]))
    & (df["magnitude"].between(mag_range[0], mag_range[1]))
    & (df["magnitude_tier"].isin(sel_mag_tiers))
    & (df["depth_km"].between(depth_range[0], depth_range[1]))
    & (df["depth_zone"].isin(sel_depth_zones))
    & (df["alert_level"].isin(sel_alerts))
    & (df["event_type"].isin(sel_types))
)
if sel_regions:
    mask &= df["region_country"].isin(sel_regions)
if tsunami_choice == "Hanya Tsunami (1)":
    mask &= df["tsunami_flag"] == 1
elif tsunami_choice == "Non-Tsunami (0)":
    mask &= df["tsunami_flag"] == 0

df_f = df.loc[mask].copy()
filtered_count = len(df_f)

# === KPI CARDS (Filtered + Total DB) ===
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Total Database", f"{total_db_count:,}")
pct = (filtered_count / total_db_count * 100) if total_db_count else 0.0
k2.metric("Event Terfilter", f"{filtered_count:,}", f"{pct:.1f}% dari DB")
k3.metric("Magnitudo Maks", f"{df_f['magnitude'].max():.2f}" if filtered_count else "–")
k4.metric("Rata-rata Kedalaman", f"{df_f['depth_km'].mean():.1f} km" if filtered_count else "–")
k5.metric("Flag Tsunami", f"{int(df_f['tsunami_flag'].sum()):,}" if filtered_count else "0")

tab_overview, tab_geo, tab_explorer, tab_audit = st.tabs([
    "Tren & Distribusi",
    "Peta Episentrum & Korelasi",
    "Data Explorer",
    "Pipeline Audit & Karantina",
])

with tab_overview:
    if df_f.empty:
        st.info("Tidak ada data yang cocok dengan kombinasi filter saat ini.")
    else:
        c1, c2 = st.columns(2)
        daily = (
            df_f.groupby("event_date_utc", as_index=False)
            .agg(event_count=("event_id", "count"), max_mag=("magnitude", "max"))
            .sort_values("event_date_utc")
        )
        fig_daily = px.line(
            daily, x="event_date_utc", y="event_count", markers=True,
            title="Tren Jumlah Event Harian (UTC)",
            labels={"event_date_utc": "Tanggal UTC", "event_count": "Jumlah Event"},
        )
        c1.plotly_chart(fig_daily, use_container_width=True)

        hourly = (
            df_f.groupby("event_hour_utc", as_index=False)
            .agg(event_count=("event_id", "count"))
            .sort_values("event_hour_utc")
        )
        fig_hourly = px.bar(
            hourly, x="event_hour_utc", y="event_count",
            title="Distribusi Aktivitas per Jam (UTC)",
            labels={"event_hour_utc": "Jam UTC", "event_count": "Jumlah Event"},
        )
        c2.plotly_chart(fig_hourly, use_container_width=True)

        c3, c4 = st.columns(2)
        mag_dist = df_f["magnitude_tier"].value_counts().reindex(mag_tier_order, fill_value=0).reset_index()
        mag_dist.columns = ["magnitude_tier", "count"]
        fig_mag = px.bar(
            mag_dist, x="magnitude_tier", y="count", color="magnitude_tier",
            title="Distribusi Kategori Magnitudo",
            labels={"magnitude_tier": "Tier Magnitudo", "count": "Jumlah Event"},
        )
        c3.plotly_chart(fig_mag, use_container_width=True)

        depth_dist = df_f["depth_zone"].value_counts().reindex(depth_zone_order, fill_value=0).reset_index()
        depth_dist.columns = ["depth_zone", "count"]
        fig_depth = px.bar(
            depth_dist, x="depth_zone", y="count", color="depth_zone",
            title="Distribusi Zona Kedalaman",
            labels={"depth_zone": "Zona Kedalaman", "count": "Jumlah Event"},
        )
        c4.plotly_chart(fig_depth, use_container_width=True)

        top_regions = (
            df_f.groupby("region_country", as_index=False)
            .agg(event_count=("event_id", "count"), max_mag=("magnitude", "max"))
            .sort_values("event_count", ascending=False)
            .head(15)
            .sort_values("event_count", ascending=True)
        )
        fig_reg = px.bar(
            top_regions, x="event_count", y="region_country", orientation="h",
            color="max_mag", title="Top 15 Negara / Wilayah Terdampak",
            labels={"event_count": "Jumlah Event", "region_country": "Wilayah", "max_mag": "Mag Maks"},
        )
        st.plotly_chart(fig_reg, use_container_width=True)

with tab_geo:
    if df_f.empty:
        st.info("Tidak ada titik episentrum untuk ditampilkan.")
    else:
        map_df = df_f.copy()
        map_df["marker_size"] = map_df["magnitude"].clip(lower=0.2)
        fig_map = px.scatter_geo(
            map_df,
            lat="latitude",
            lon="longitude",
            color="depth_zone",
            size="marker_size",
            hover_name="place_raw",
            hover_data={
                "event_time_utc": True,
                "magnitude": ":.2f",
                "depth_km": ":.1f",
                "tsunami_flag": True,
                "alert_level": True,
                "marker_size": False,
            },
            projection="natural earth",
            title="Peta Episentrum Interaktif",
        )
        fig_map.update_layout(height=500, margin={"l": 0, "r": 0, "t": 40, "b": 0})
        st.plotly_chart(fig_map, use_container_width=True)

        fig_corr = px.scatter(
            df_f, x="depth_km", y="magnitude",
            color="tsunami_flag", symbol="depth_zone",
            hover_data=["place_raw", "region_country", "significance"],
            title="Korelasi Kedalaman vs Magnitudo (Indikator Tsunami)",
            labels={"depth_km": "Kedalaman (km)", "magnitude": "Magnitudo", "tsunami_flag": "Tsunami Flag"},
        )
        st.plotly_chart(fig_corr, use_container_width=True)

with tab_explorer:
    search_q = st.text_input("Cari berdasarkan Event ID, lokasi mentah, atau negara/wilayah:")
    df_exp = df_f
    if search_q:
        q = search_q.strip().lower()
        df_exp = df_f[
            df_f["event_id"].str.lower().str.contains(q, na=False)
            | df_f["place_raw"].fillna("").str.lower().str.contains(q, na=False)
            | df_f["region_country"].str.lower().str.contains(q, na=False)
        ]
    st.write(f"Menampilkan **{len(df_exp):,}** baris.")
    st.dataframe(df_exp, use_container_width=True, hide_index=True)
    csv_bytes = df_exp.to_csv(index=False).encode("utf-8")
    st.download_button("Download Hasil Filter (CSV)", csv_bytes, file_name="filtered_events.csv", mime="text/csv")

with tab_audit:
    audit_df = load_audit()
    st.subheader("Riwayat Eksekusi Pipeline (`pipeline_run_audit`)")
    if audit_df.empty:
        st.info("Belum ada riwayat run.")
    else:
        st.dataframe(audit_df, use_container_width=True, hide_index=True)

    quarantine_df = load_quarantine()
    st.subheader("Ringkasan Karantina Kualitas Data (`earthquake_quarantine`)")
    if quarantine_df.empty:
        st.success("Tidak ada rekaman yang dikarantina pada run yang tercatat.")
    else:
        reasons = quarantine_df["rejection_reason"].str.split("|").explode().value_counts().reset_index()
        reasons.columns = ["rule", "count"]
        fig_q = px.bar(reasons, x="rule", y="count", title="Frekuensi Pelanggaran Aturan Kualitas")
        st.plotly_chart(fig_q, use_container_width=True)
        st.dataframe(quarantine_df, use_container_width=True, hide_index=True)