
"""
AeroPulse Command Center
=======================

A single Streamlit application with two dashboard experiences:

1. General Public Dashboard
2. Operational Control Dashboard

Data sources:
- PostgreSQL flight views
- ADS-B aircraft position views
- AviationWeather.gov METAR and TAF views
- Open-Meteo model weather views

Run:
    streamlit run app.py
"""

from __future__ import annotations

from datetime import datetime

import pandas as pd
import plotly.express as px
import pydeck as pdk
import psycopg2
import streamlit as st

import config


# ================================================================
# PAGE CONFIGURATION
# ================================================================

st.set_page_config(
    page_title="AeroPulse | Command Center",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded",
)


# ================================================================
# DESIGN
# ================================================================

st.markdown(
    """
    <style>
    .block-container {
        padding-top: 1.4rem;
        padding-bottom: 2rem;
        max-width: 1600px;
    }

    [data-testid="stMetric"] {
        background: rgba(128, 128, 128, 0.07);
        border: 1px solid rgba(128, 128, 128, 0.15);
        padding: 16px;
        border-radius: 12px;
    }

    .hero {
        padding: 24px 28px;
        border-radius: 16px;
        background: linear-gradient(
            115deg,
            #102b46,
            #174a68,
            #176b78
        );
        color: white;
        margin-bottom: 20px;
    }

    .hero h1 {
        color: white;
        margin-bottom: 5px;
        font-size: 2.15rem;
    }

    .hero p {
        color: #dbeafe;
        margin-bottom: 0;
    }

    .section-label {
        font-size: 0.78rem;
        font-weight: 700;
        letter-spacing: 0.12em;
        color: #64748b;
        text-transform: uppercase;
        margin-bottom: 5px;
    }

    .status-note {
        border-radius: 10px;
        padding: 12px 15px;
        background: rgba(128,128,128,0.08);
        margin-bottom: 12px;
    }

    footer {
        visibility: hidden;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


# ================================================================
# DATABASE VIEW WHITELIST
# ================================================================

VIEWS = {
    "public_flights": "vw_aeropulse_public_flight_board",
    "operational_flights": "vw_aeropulse_operational_flights",
    "operational_summary": "vw_aeropulse_operational_summary",
    "alerts": "vw_aeropulse_alerts",

    "adsb_positions": "vw_aeropulse_adsb_latest_positions",
    "adsb_live_map": "vw_aeropulse_adsb_live_map",
    "adsb_summary": "vw_aeropulse_adsb_fleet_summary",

    "metar": "vw_aeropulse_weather_latest_metar",
    "model": "vw_aeropulse_weather_latest_model",
    "hourly": "vw_aeropulse_weather_latest_hourly",
    "taf": "vw_aeropulse_weather_latest_taf_periods",
}


# ================================================================
# DATABASE FUNCTIONS
# ================================================================

@st.cache_data(ttl=20, show_spinner=False)
def load_view(view_name: str):
    """Load one approved PostgreSQL dashboard view."""

    if view_name not in VIEWS.values():
        return pd.DataFrame(), "View is not permitted."

    conn = None

    try:
        conn = psycopg2.connect(**config.POSTGRES_CONFIG)

        df = pd.read_sql_query(
            f'SELECT * FROM "{view_name}" LIMIT 2000',
            conn,
        )

        return df, None

    except Exception as exc:
        return pd.DataFrame(), str(exc)

    finally:
        if conn is not None:
            conn.close()


def load_all_data():
    """Load all dashboard datasets."""

    result = {}

    for key, view_name in VIEWS.items():
        result[key] = load_view(view_name)

    return result


def clear_dashboard_cache():
    load_view.clear()


# ================================================================
# DATA HELPERS
# ================================================================

def find_column(df: pd.DataFrame, names: list[str]):
    """Find the first available column from a list of alternatives."""

    if df is None or df.empty:
        return None

    lookup = {
        str(column).lower(): column
        for column in df.columns
    }

    for name in names:
        found = lookup.get(name.lower())

        if found is not None:
            return found

    return None


def first_value(df, names, default=None):
    column = find_column(df, names)

    if column is None or df.empty:
        return default

    value = df.iloc[0][column]

    if pd.isna(value):
        return default

    return value


def safe_number(value, default=0.0):
    try:
        if pd.isna(value):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def count_unique(df, names):
    column = find_column(df, names)

    if column is None:
        return len(df)

    return int(df[column].dropna().nunique())


def get_delayed_count(df):
    status_col = find_column(
        df,
        ["delay_status", "delay_category"]
    )

    if status_col:
        values = df[status_col].astype(str).str.upper()

        return int(
            values.isin(
                [
                    "DELAYED",
                    "HIGH",
                    "MODERATE",
                    "HIGH_DELAY",
                    "MODERATE_DELAY",
                    "SIGNIFICANT_DELAY",
                ]
            ).sum()
        )

    delay_col = find_column(
        df,
        [
            "departure_delay_minutes",
            "dep_delay",
            "departure_delay",
        ],
    )

    if delay_col:
        values = pd.to_numeric(
            df[delay_col],
            errors="coerce"
        ).fillna(0)

        return int((values > 0).sum())

    return 0


def clean_display_frame(df, max_rows=150):
    """Remove internal JSON payloads from normal dashboard tables."""

    if df is None or df.empty:
        return pd.DataFrame()

    result = df.copy()

    hidden = [
        column
        for column in result.columns
        if any(
            word in str(column).lower()
            for word in [
                "raw_payload",
                "raw_values",
                "raw_period",
                "cloud_layers",
            ]
        )
    ]

    result = result.drop(
        columns=hidden,
        errors="ignore"
    )

    return result.head(max_rows)


def dataframe_table(df, max_rows=150):
    if df is None or df.empty:
        st.info("No records are available yet.")
        return

    st.dataframe(
        clean_display_frame(df, max_rows),
        use_container_width=True,
        hide_index=True,
    )


def localize_time_column(df, column):
    if column not in df.columns:
        return df

    result = df.copy()

    result[column] = (
        pd.to_datetime(
            result[column],
            utc=True,
            errors="coerce"
        )
        .dt.tz_convert("Asia/Kolkata")
    )

    return result


# ================================================================
# FLIGHT HELPERS
# ================================================================

def get_flight_metrics(df):
    if df is None or df.empty:
        return 0, 0, 0

    total = count_unique(
        df,
        [
            "flight_iata",
            "flight_key",
            "flight_identity",
            "flight_number",
            "flight_no",
        ],
    )

    delayed = get_delayed_count(df)

    status_col = find_column(
        df,
        ["delay_status", "flight_status"]
    )

    on_time = 0

    if status_col:
        values = df[status_col].astype(str).str.upper()

        on_time = int(
            values.isin(
                ["ON_TIME", "ON TIME", "SCHEDULED"]
            ).sum()
        )

    return total, delayed, on_time


# ================================================================
# AIRCRAFT MAP
# ================================================================

def aircraft_map(df, height=510):
    """
    Display last-known aircraft positions.

    Green markers = fresh within the database's 120-second threshold.
    Amber markers = last-known, but currently stale.
    """

    if df is None or df.empty:
        st.info("No aircraft position records are available.")
        return

    required = {"latitude", "longitude"}

    if not required.issubset(df.columns):
        st.warning("Aircraft position columns are unavailable.")
        return

    points = df.copy()

    points["latitude"] = pd.to_numeric(
        points["latitude"],
        errors="coerce"
    )

    points["longitude"] = pd.to_numeric(
        points["longitude"],
        errors="coerce"
    )

    points = points.dropna(
        subset=["latitude", "longitude"]
    )

    if points.empty:
        st.info("No mappable aircraft positions.")
        return

    if "position_is_fresh" not in points.columns:
        points["position_is_fresh"] = False

    points["position_is_fresh"] = (
        points["position_is_fresh"]
        .fillna(False)
        .astype(bool)
    )

    points["marker_color"] = points[
        "position_is_fresh"
    ].apply(
        lambda fresh: (
            [16, 185, 129, 220]
            if fresh
            else [245, 158, 11, 220]
        )
    )

    aircraft_layer = pdk.Layer(
        "ScatterplotLayer",
        data=points,
        get_position="[longitude, latitude]",
        get_fill_color="marker_color",
        get_line_color=[30, 41, 59, 180],
        get_radius=5000,
        radius_min_pixels=5,
        radius_max_pixels=15,
        stroked=True,
        filled=True,
        pickable=True,
        auto_highlight=True,
    )

    airport_df = pd.DataFrame(
        [{
            "latitude": config.AIRPORT_LAT,
            "longitude": config.AIRPORT_LON,
        }]
    )

    airport_layer = pdk.Layer(
        "ScatterplotLayer",
        data=airport_df,
        get_position="[longitude, latitude]",
        get_fill_color=[37, 99, 235, 245],
        get_line_color=[255, 255, 255, 255],
        get_radius=9000,
        radius_min_pixels=8,
        stroked=True,
        pickable=True,
    )

    view_state = pdk.ViewState(
        latitude=config.AIRPORT_LAT,
        longitude=config.AIRPORT_LON,
        zoom=6.2,
        pitch=30,
        bearing=0,
    )

    tooltip = {
        "html": """
        <b>{callsign}</b><br/>
        ICAO24: {icao24}<br/>
        Type: {aircraft_type}<br/>
        Altitude: {altitude_baro_ft} ft<br/>
        Speed: {ground_speed_kt} kt<br/>
        Position age: {live_position_age_seconds} sec<br/>
        Fresh: {position_is_fresh}
        """,
        "style": {
            "backgroundColor": "#102b46",
            "color": "white",
        },
    }

    deck = pdk.Deck(
        layers=[
            aircraft_layer,
            airport_layer,
        ],
        initial_view_state=view_state,
        tooltip=tooltip,
    )

    st.pydeck_chart(
        deck,
        use_container_width=True,
        height=height,
    )

    fresh_count = int(
        points["position_is_fresh"].sum()
    )

    stale_count = len(points) - fresh_count

    col1, col2 = st.columns(2)

    col1.caption(f"🟢 Fresh positions: {fresh_count}")
    col2.caption(f"🟠 Last-known positions: {stale_count}")


# ================================================================
# WEATHER DISPLAY
# ================================================================

def render_weather_cards(metar, model):
    """Display actual METAR and model conditions separately."""

    st.markdown("### Airport weather intelligence")

    metar_row = (
        metar.iloc[0]
        if metar is not None and not metar.empty
        else None
    )

    model_row = (
        model.iloc[0]
        if model is not None and not model.empty
        else None
    )

    left, right = st.columns(2)

    with left:
        st.markdown("#### Airport observation · METAR")

        if metar_row is None:
            st.info("No METAR observation available.")
        else:
            category = metar_row.get(
                "flight_category",
                "Unknown"
            )

            a, b, c = st.columns(3)

            a.metric(
                "Temperature",
                (
                    f"{metar_row['temperature_c']} °C"
                    if pd.notna(metar_row.get("temperature_c"))
                    else "—"
                )
            )

            b.metric(
                "Flight category",
                str(category)
            )

            wind = metar_row.get("wind_speed_kt")

            c.metric(
                "Wind",
                f"{wind} kt" if pd.notna(wind) else "—"
            )

            st.caption(
                f"Raw visibility: "
                f"{metar_row.get('visibility_raw', '—')} | "
                f"Wind direction: "
                f"{metar_row.get('wind_direction_deg', '—')}°"
            )

            st.caption(
                f"Observation: "
                f"{metar_row.get('observation_time', '—')}"
            )

    with right:
        st.markdown("#### Model conditions · Open-Meteo")

        if model_row is None:
            st.info("No model weather snapshot available.")
        else:
            a, b, c = st.columns(3)

            a.metric(
                "Temperature",
                f"{model_row.get('temperature_c', '—')} °C"
            )

            b.metric(
                "Humidity",
                f"{model_row.get('relative_humidity_pct', '—')}%"
            )

            c.metric(
                "Wind",
                f"{model_row.get('wind_speed_kmh', '—')} km/h"
            )

            st.caption(
                f"Cloud cover: "
                f"{model_row.get('cloud_cover_pct', '—')}% | "
                f"Gust: {model_row.get('wind_gust_kmh', '—')} km/h"
            )

            st.caption(
                f"Model time: {model_row.get('model_time', '—')}"
            )


def render_hourly_forecast(hourly):
    st.markdown("### Hourly weather forecast")

    if hourly is None or hourly.empty:
        st.info("No hourly forecast records available.")
        return

    frame = localize_time_column(
        hourly,
        "forecast_time"
    )

    temperature_col = find_column(
        frame,
        ["temperature_c"]
    )

    rain_col = find_column(
        frame,
        ["precipitation_prob_pct"]
    )

    wind_col = find_column(
        frame,
        ["wind_speed_kmh"]
    )

    if temperature_col is None:
        st.info("Temperature forecast is unavailable.")
        return

    chart_cols = st.columns(
        [2, 1],
        gap="large"
    )

    with chart_cols[0]:
        fig = px.line(
            frame,
            x="forecast_time",
            y=temperature_col,
            markers=True,
            title="Temperature forecast",
            labels={
                "forecast_time": "Time (IST)",
                temperature_col: "Temperature (°C)",
            },
            template="plotly_white",
        )

        fig.update_layout(
            height=300,
            margin=dict(l=15, r=15, t=50, b=15),
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

    with chart_cols[1]:
        if rain_col:
            fig = px.bar(
                frame,
                x="forecast_time",
                y=rain_col,
                title="Rain probability",
                labels={
                    "forecast_time": "Time (IST)",
                    rain_col: "Probability (%)",
                },
                template="plotly_white",
            )

            fig.update_layout(
                height=300,
                margin=dict(l=15, r=15, t=50, b=15),
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

        elif wind_col:
            st.metric(
                "Latest forecast wind",
                f"{safe_number(frame[wind_col].iloc[0]):.1f} km/h"
            )


def render_taf(taf):
    st.markdown("### Airport forecast · TAF")

    if taf is None or taf.empty:
        st.info("No TAF forecast periods available.")
        return

    frame = taf.copy()

    for column in ["valid_from", "valid_to"]:
        if column in frame.columns:
            frame[column] = (
                pd.to_datetime(
                    frame[column],
                    utc=True,
                    errors="coerce"
                )
                .dt.tz_convert("Asia/Kolkata")
                .dt.strftime("%d %b %H:%M IST")
            )

    if "visibility_sm" in frame.columns:
        frame["visibility_km"] = (
            pd.to_numeric(
                frame["visibility_sm"],
                errors="coerce"
            ) * 1.60934
        ).round(2)

    desired = [
        "period_index",
        "valid_from",
        "valid_to",
        "change_indicator",
        "weather_code",
        "visibility_km",
        "wind_direction_deg",
        "wind_speed_kt",
        "wind_gust_kt",
    ]

    columns = [
        col for col in desired
        if col in frame.columns
    ]

    st.dataframe(
        frame[columns],
        use_container_width=True,
        hide_index=True,
    )


# ================================================================
# FLIGHT TABLES AND CHARTS
# ================================================================

def render_flight_board(df, title):
    st.markdown(f"### {title}")

    if df is None or df.empty:
        st.info("No flight records currently available.")
        return

    desired = [
        "flight_iata",
        "flight_key",
        "flight_identity",
        "flight_number",
        "airline_name",
        "airline",
        "dep_airport",
        "dep_iata",
        "departure_airport",
        "arr_airport",
        "arr_iata",
        "arrival_airport",
        "flight_status",
        "delay_status",
        "dep_delay",
        "arr_delay",
        "departure_delay",
        "arrival_delay",
        "flight_phase",
        "updated_at",
    ]

    columns = []

    for name in desired:
        found = find_column(df, [name])

        if found is not None and found not in columns:
            columns.append(found)

    if not columns:
        dataframe_table(df)
    else:
        st.dataframe(
            df[columns].head(150),
            use_container_width=True,
            hide_index=True,
        )


def render_delay_chart(df):
    if df is None or df.empty:
        return

    column = find_column(
        df,
        ["delay_status", "flight_phase"]
    )

    if column is None:
        return

    chart_data = (
        df[column]
        .fillna("Unknown")
        .astype(str)
        .value_counts()
        .rename_axis("Category")
        .reset_index(name="Flights")
    )

    fig = px.bar(
        chart_data,
        x="Category",
        y="Flights",
        color="Category",
        title="Flight status distribution",
        template="plotly_white",
    )

    fig.update_layout(
        showlegend=False,
        height=300,
        margin=dict(l=15, r=15, t=50, b=15),
    )

    st.plotly_chart(
        fig,
        use_container_width=True
    )


# ================================================================
# PUBLIC DASHBOARD
# ================================================================

def render_public_dashboard(data):
    flights, flight_error = data["public_flights"]
    aircraft, aircraft_error = data["adsb_positions"]
    metar, metar_error = data["metar"]
    model, model_error = data["model"]
    hourly, hourly_error = data["hourly"]

    st.markdown(
        """
        <div class="hero">
            <div class="section-label" style="color:#bfdbfe">
                BENGALURU INTERNATIONAL AIRPORT · BLR
            </div>
            <h1>Good day. Welcome to AeroPulse.</h1>
            <p>
                Flight information, aircraft activity and airport
                weather intelligence in one place.
            </p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    total, delayed, on_time = get_flight_metrics(flights)

    aircraft_count = (
        len(aircraft)
        if aircraft is not None
        else 0
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Flights tracked", total)
    c2.metric("Delayed flights", delayed)
    c3.metric("On-time / scheduled", on_time)
    c4.metric("Aircraft positions", aircraft_count)

    st.divider()

    render_weather_cards(
        metar,
        model
    )

    st.divider()

    left, right = st.columns(
        [1.5, 1],
        gap="large"
    )

    with left:
        st.markdown("### Aircraft activity around Bengaluru")

        aircraft_map(
            aircraft,
            height=440
        )

        if aircraft is not None and not aircraft.empty:
            st.caption(
                "Map shows the latest stored aircraft positions. "
                "Amber points are last-known positions, not live positions."
            )

    with right:
        render_delay_chart(flights)

        render_hourly_forecast(hourly)

    st.divider()

    render_flight_board(
        flights,
        "Flight information board"
    )

    if flight_error:
        st.warning(
            f"Flight data could not be loaded: {flight_error}"
        )

    for name, error in [
        ("Aircraft positions", aircraft_error),
        ("METAR", metar_error),
        ("Model weather", model_error),
        ("Hourly forecast", hourly_error),
    ]:
        if error:
            st.warning(f"{name}: {error}")


# ================================================================
# OPERATIONAL DASHBOARD
# ================================================================

def render_operations_dashboard(data):
    flights, flight_error = data["operational_flights"]
    aircraft, aircraft_error = data["adsb_positions"]
    summary, summary_error = data["operational_summary"]
    alerts, alerts_error = data["alerts"]

    metar, metar_error = data["metar"]
    model, model_error = data["model"]
    hourly, hourly_error = data["hourly"]
    taf, taf_error = data["taf"]

    fleet, fleet_error = data["adsb_summary"]

    st.markdown(
        """
        <div class="hero">
            <div class="section-label" style="color:#bfdbfe">
                AEROPULSE · OPERATIONAL VIEW
            </div>
            <h1>Airport Operations Center</h1>
            <p>
                Flight monitoring · Aircraft positions ·
                Weather intelligence · Data quality
            </p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    total, delayed, _ = get_flight_metrics(flights)

    fresh = safe_number(
        first_value(
            fleet,
            ["fresh_aircraft_positions"]
        )
    )

    airborne = safe_number(
        first_value(
            fleet,
            ["airborne_aircraft"]
        )
    )

    ground = safe_number(
        first_value(
            fleet,
            ["ground_aircraft"]
        )
    )

    alert_count = (
        len(alerts)
        if alerts is not None
        else 0
    )

    c1, c2, c3, c4, c5 = st.columns(5)

    c1.metric("Flights", total)
    c2.metric("Delayed flights", delayed)
    c3.metric("Fresh aircraft", int(fresh))
    c4.metric("Airborne aircraft", int(airborne))
    c5.metric("Alerts", alert_count)

    if fleet_error:
        st.warning(f"Aircraft summary: {fleet_error}")

    if aircraft is not None and not aircraft.empty:
        stale_count = len(aircraft) - int(fresh)

        if fresh == 0:
            st.warning(
                f"No aircraft positions meet the 120-second freshness "
                f"threshold. {stale_count} last-known positions are "
                "available. Start the ADS-B producer on its controlled "
                "polling schedule to refresh them."
            )

    st.divider()

    st.markdown("## Aircraft surveillance")

    aircraft_map(
        aircraft,
        height=560
    )

    if aircraft is not None and not aircraft.empty:
        st.caption(
            f"Latest stored records: {len(aircraft)} aircraft. "
            "Position freshness is evaluated using the database view."
        )

    st.divider()

    render_weather_cards(
        metar,
        model
    )

    render_taf(taf)

    render_hourly_forecast(hourly)

    st.divider()

    left, right = st.columns(
        [1.5, 1],
        gap="large"
    )

    with left:
        render_flight_board(
            flights,
            "Operational flight monitor"
        )

    with right:
        st.markdown("### Flight and operations summary")
        dataframe_table(summary, max_rows=40)

    st.divider()

    st.markdown("## Alerts and exceptions")

    if alerts is None or alerts.empty:
        st.info("No alert records are currently available.")
    else:
        dataframe_table(alerts, max_rows=100)

    st.divider()

    st.markdown("## Data source health")

    source_rows = []

    datasets = [
        ("Flight events", flights),
        ("ADS-B positions", aircraft),
        ("Airport METAR", metar),
        ("Model weather", model),
        ("TAF periods", taf),
        ("Hourly forecast", hourly),
    ]

    for name, frame in datasets:
        source_rows.append(
            {
                "Data source": name,
                "Records available": (
                    len(frame)
                    if frame is not None
                    else 0
                ),
                "Status": (
                    "Available"
                    if frame is not None and not frame.empty
                    else "No data"
                ),
            }
        )

    st.dataframe(
        pd.DataFrame(source_rows),
        use_container_width=True,
        hide_index=True,
    )

    for name, error in [
        ("Flights", flight_error),
        ("Aircraft", aircraft_error),
        ("Operational summary", summary_error),
        ("Alerts", alerts_error),
        ("METAR", metar_error),
        ("Model weather", model_error),
        ("Hourly forecast", hourly_error),
        ("TAF", taf_error),
    ]:
        if error:
            st.warning(f"{name}: {error}")


# ================================================================
# APPLICATION ENTRY POINT
# ================================================================

def main():

    st.sidebar.markdown(
        """
        <div style="padding:8px 0 20px 0">
            <div style="font-size:1.4rem;font-weight:800">
                ✈️ AeroPulse
            </div>
            <div style="font-size:0.78rem;color:gray">
                AIRPORT INTELLIGENCE PLATFORM
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    page = st.sidebar.radio(
        "DASHBOARD",
        [
            "General Public",
            "Operations Center",
        ],
        index=0,
    )

    st.sidebar.divider()

    if st.sidebar.button(
        "↻ Refresh dashboard data",
        use_container_width=True
    ):
        clear_dashboard_cache()
        st.rerun()

    st.sidebar.caption(
        "Data refresh cache: 20 seconds"
    )

    st.sidebar.divider()

    st.sidebar.markdown("**AIRPORT**")
    st.sidebar.markdown("Bengaluru · BLR / VOBL")

    st.sidebar.markdown("**DATA PLATFORM**")
    st.sidebar.caption(
        "Python · Kafka · Flink · PostgreSQL"
    )

    st.sidebar.caption(
        f"Database: {config.POSTGRES_CONFIG['dbname']}"
    )

    st.sidebar.divider()

    st.sidebar.caption(
        "AeroPulse Academic Project · Assignment 4"
    )

    st.markdown(
        '<div class="section-label">'
        'LIVE DATA · BENGALURU INTERNATIONAL AIRPORT'
        '</div>',
        unsafe_allow_html=True,
    )

    try:
        with st.spinner("Loading AeroPulse data..."):
            data = load_all_data()

    except Exception as exc:
        st.error(f"Dashboard loading failed: {exc}")
        st.stop()

    st.caption(
        "Dashboard refreshed: "
        + datetime.now().astimezone().strftime(
            "%d %b %Y · %I:%M:%S %p %Z"
        )
    )

    if page == "General Public":
        render_public_dashboard(data)
    else:
        render_operations_dashboard(data)

    st.divider()

    st.caption(
        "AeroPulse provides informational flight and weather data. "
        "It is not an official air traffic control or aviation safety system."
    )


if __name__ == "__main__":
    main()
