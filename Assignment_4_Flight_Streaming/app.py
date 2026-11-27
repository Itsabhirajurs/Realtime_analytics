
"""
AEROPULSE COMMAND CENTER
General Public + Operational Control Dashboard

Run:
    streamlit run app.py

Data architecture:
    AviationStack -> Kafka -> Flink -> PostgreSQL
    ADS-B          -> Kafka -> PostgreSQL
    METAR / TAF    -> Kafka -> PostgreSQL
    Open-Meteo     -> Kafka -> PostgreSQL

This application reads PostgreSQL views only.
It does not start or schedule ingestion services.
"""

from __future__ import annotations

from datetime import datetime

import pandas as pd
import plotly.express as px
import pydeck as pdk
import psycopg2
import streamlit as st

import config


# =============================================================================
# 1. PAGE CONFIGURATION
# =============================================================================

st.set_page_config(
    page_title="AeroPulse | Airport Intelligence",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    .block-container {
        max-width: 1680px;
        padding-top: 1.2rem;
        padding-bottom: 2rem;
    }

    [data-testid="stMetric"] {
        background: rgba(100,116,139,.075);
        border: 1px solid rgba(148,163,184,.22);
        border-radius: 13px;
        padding: 13px 15px;
    }

    [data-testid="stMetricLabel"] p {
        font-size: .82rem;
    }

    [data-testid="stMetricValue"] {
        font-weight: 750;
    }

    .ap-hero {
        border-radius: 18px;
        padding: 25px 29px;
        margin: 2px 0 18px 0;
        color: white;
        background: linear-gradient(
            115deg, #10243a 0%, #174c68 58%, #0f766e 100%
        );
        box-shadow: 0 8px 24px rgba(15,35,55,.14);
    }

    .ap-hero .eyebrow {
        color: #bae6fd;
        font-size: .72rem;
        font-weight: 800;
        letter-spacing: .16em;
        text-transform: uppercase;
    }

    .ap-hero h1 {
        color: white;
        font-size: 2rem;
        line-height: 1.16;
        margin: .35rem 0 .45rem 0;
    }

    .ap-hero p {
        color: #e0f2fe;
        margin: 0;
        font-size: .96rem;
    }

    .ap-section {
        color: #64748b;
        font-size: .72rem;
        font-weight: 800;
        letter-spacing: .14em;
        text-transform: uppercase;
        margin: 4px 0 7px 0;
    }

    [data-testid="stDataFrame"] {
        border: 1px solid rgba(148,163,184,.18);
        border-radius: 10px;
    }

    footer {
        visibility: hidden;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


# =============================================================================
# 2. POSTGRESQL VIEW WHITELIST
# =============================================================================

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


# =============================================================================
# 3. DATABASE ACCESS
# =============================================================================

@st.cache_data(ttl=15, show_spinner=False)
def load_all_data():

    result = {
        key: (pd.DataFrame(), None)
        for key in VIEWS
    }

    connection = None

    try:
        connection = psycopg2.connect(
            **config.POSTGRES_CONFIG
        )

        for key, view_name in VIEWS.items():

            try:
                frame = pd.read_sql_query(
                    f'SELECT * FROM "{view_name}" LIMIT 5000',
                    connection,
                )
                result[key] = (frame, None)

            except Exception as exc:
                connection.rollback()
                result[key] = (pd.DataFrame(), str(exc))

    except Exception as exc:

        message = f"PostgreSQL connection failed: {exc}"

        result = {
            key: (pd.DataFrame(), message)
            for key in VIEWS
        }

    finally:
        if connection is not None:
            connection.close()

    return result


def clear_dashboard_cache():
    load_all_data.clear()


def dataset(data, key):
    return data.get(
        key,
        (pd.DataFrame(), "Dataset not configured."),
    )


# =============================================================================
# 4. GENERAL DATA HELPERS
# =============================================================================

def find_column(df, candidates):

    if df is None or df.empty:
        return None

    lookup = {
        str(column).lower(): column
        for column in df.columns
    }

    for candidate in candidates:
        if candidate.lower() in lookup:
            return lookup[candidate.lower()]

    return None


def safe_value(value, default=None):

    if value is None:
        return default

    try:
        if bool(pd.isna(value)):
            return default
    except (TypeError, ValueError):
        pass

    return value


def numeric_series(df, candidates):

    column = find_column(df, candidates)

    if column is None or df is None or df.empty:
        return None

    return pd.to_numeric(
        df[column],
        errors="coerce",
    )


def format_number(value, decimals=0, suffix=""):

    value = safe_value(value)

    if value is None:
        return "N/A"

    try:
        number = float(value)

        if pd.isna(number):
            return "N/A"

        return f"{number:,.{decimals}f}{suffix}"

    except (TypeError, ValueError):
        return str(value)


def format_timestamp(value):

    value = safe_value(value)

    if value is None:
        return "Not available"

    try:
        timestamp = pd.to_datetime(
            value,
            utc=True,
            errors="coerce",
        )

        if pd.isna(timestamp):
            return str(value)

        return timestamp.tz_convert(
            "Asia/Kolkata"
        ).strftime(
            "%d %b %Y · %I:%M:%S %p IST"
        )

    except Exception:
        return str(value)


def truth_mask(series):

    return (
        series.astype(str)
        .str.strip()
        .str.lower()
        .isin({"true", "1", "t", "yes", "y"})
    )


def unique_count(df, candidates):

    if df is None or df.empty:
        return 0

    column = find_column(df, candidates)

    if column:
        return int(df[column].dropna().nunique())

    return len(df)


def first_value(df, candidates, default=None):

    column = find_column(df, candidates)

    if column is None or df is None or df.empty:
        return default

    return safe_value(
        df.iloc[0][column],
        default,
    )


# =============================================================================
# 5. FLIGHT KPI CALCULATIONS
# =============================================================================

def blr_route_count(df):

    if df is None or df.empty:
        return 0

    flag = find_column(df, ["is_blr_route"])

    if flag:
        return int(truth_mask(df[flag]).sum())

    departure = find_column(
        df,
        ["dep_iata", "departure_iata", "origin_iata"],
    )

    arrival = find_column(
        df,
        ["arr_iata", "arrival_iata", "destination_iata"],
    )

    if not departure and not arrival:
        return None

    mask = pd.Series(False, index=df.index)

    if departure:
        mask |= (
            df[departure]
            .astype(str)
            .str.upper()
            .isin(["BLR", "VOBL"])
        )

    if arrival:
        mask |= (
            df[arrival]
            .astype(str)
            .str.upper()
            .isin(["BLR", "VOBL"])
        )

    return int(mask.sum())


def flight_metrics(df):

    if df is None or df.empty:
        return {
            "total": 0,
            "delayed": 0,
            "on_time": 0,
            "active": 0,
            "avg_delay": None,
            "blr": 0,
        }

    total = unique_count(
        df,
        [
            "flight_iata",
            "flight_key",
            "flight_identity",
            "flight_number",
            "flight_no",
        ],
    )

    status_column = find_column(
        df,
        ["delay_status", "delay_category"],
    )

    delayed = 0
    on_time = 0

    if status_column:

        statuses = (
            df[status_column]
            .fillna("")
            .astype(str)
            .str.upper()
            .str.strip()
        )

        # LOW_DELAY must also be counted as a delayed classification.
        delayed_pattern = (
            r"(^DELAYED$|LOW_DELAY|MODERATE_DELAY|"
            r"HIGH_DELAY|SIGNIFICANT_DELAY|^HIGH$|^MODERATE$)"
        )

        on_time_pattern = (
            r"(^ON_TIME$|^ON TIME$|^SCHEDULED$|^EARLY$)"
        )

        delayed = int(
            statuses.str.contains(
                delayed_pattern,
                regex=True,
            ).sum()
        )

        on_time = int(
            statuses.str.contains(
                on_time_pattern,
                regex=True,
            ).sum()
        )

    else:

        delay_values = numeric_series(
            df,
            [
                "dep_delay",
                "departure_delay",
                "departure_delay_minutes",
            ],
        )

        if delay_values is not None:
            delayed = int((delay_values > 0).sum())

    phase_column = find_column(
        df,
        ["flight_phase"],
    )

    active = 0

    if phase_column:

        active_phases = {
            "EN_ROUTE",
            "CRUISING",
            "AIRBORNE",
            "APPROACH",
            "APPROACHING",
            "LANDING",
            "CLIMB",
            "DESCENDING",
            "IN_AIR",
        }

        phases = (
            df[phase_column]
            .fillna("")
            .astype(str)
            .str.upper()
            .str.replace(" ", "_", regex=False)
        )

        active = int(
            phases.isin(active_phases).sum()
        )

    # This is the mean across available departure/arrival delay fields,
    # not a mean of one combined value per unique flight.
    delay_columns = []

    for candidates in (
        ["dep_delay", "departure_delay", "departure_delay_minutes"],
        ["arr_delay", "arrival_delay", "arrival_delay_minutes"],
    ):

        values = numeric_series(df, candidates)

        if values is not None:
            delay_columns.append(values)

    average_delay = None

    if delay_columns:

        values = pd.concat(
            delay_columns
        ).dropna()

        if not values.empty:
            average_delay = float(values.mean())

    return {
        "total": total,
        "delayed": delayed,
        "on_time": on_time,
        "active": active,
        "avg_delay": average_delay,
        "blr": blr_route_count(df),
    }


# =============================================================================
# 6. ADS-B FRESHNESS KPI
# =============================================================================

def freshness_metrics(positions, live_positions):

    total = (
        len(positions)
        if positions is not None
        else 0
    )

    fresh = (
        len(live_positions)
        if live_positions is not None
        else 0
    )

    valid_coordinates = 0

    if positions is not None and not positions.empty:

        latitude = numeric_series(
            positions,
            ["latitude", "lat"],
        )

        longitude = numeric_series(
            positions,
            ["longitude", "lon", "lng"],
        )

        if latitude is not None and longitude is not None:

            valid_coordinates = int(
                (
                    latitude.notna()
                    & longitude.notna()
                ).sum()
            )

    stale = max(total - fresh, 0)

    fresh_pct = (
        100 * fresh / total
        if total
        else 0.0
    )

    return {
        "total": total,
        "fresh": fresh,
        "stale": stale,
        "valid_coords": valid_coordinates,
        "fresh_pct": fresh_pct,
    }


# =============================================================================
# 7. ALERT AND TELEMETRY KPI
# =============================================================================

def alert_metrics(alerts):

    if alerts is None or alerts.empty:
        return {
            "total": 0,
            "critical": 0,
            "high": 0,
            "warning": 0,
        }

    column = find_column(
        alerts,
        ["severity", "alert_severity", "priority"],
    )

    if not column:
        return {
            "total": len(alerts),
            "critical": 0,
            "high": 0,
            "warning": 0,
        }

    severity = (
        alerts[column]
        .fillna("UNKNOWN")
        .astype(str)
        .str.upper()
    )

    return {
        "total": len(alerts),
        "critical": int(
            severity.str.contains("CRITICAL", regex=False).sum()
        ),
        "high": int(
            severity.str.fullmatch("HIGH").sum()
        ),
        "warning": int(
            severity.str.contains(
                "WARN|MEDIUM|MODERATE",
                regex=True,
            ).sum()
        ),
    }


def telemetry_metrics(df):

    result = {
        "complete": 0,
        "incomplete": 0,
        "complete_pct": None,
        "anomalies": 0,
        "none_detected": 0,
        "unclassified": 0,
    }

    if df is None or df.empty:
        return result

    quality_column = find_column(
        df,
        ["telemetry_quality", "data_quality"],
    )

    if quality_column:

        quality = (
            df[quality_column]
            .fillna("UNKNOWN")
            .astype(str)
            .str.upper()
            .str.strip()
        )

        result["complete"] = int(
            quality.str.contains(
                "COMPLETE",
                regex=False,
            ).sum()
        )

        result["incomplete"] = len(df) - result["complete"]

        result["complete_pct"] = (
            100 * result["complete"] / len(df)
        )

    else:

        result["incomplete"] = len(df)

    anomaly_column = find_column(
        df,
        ["telemetry_anomaly", "anomaly_type"],
    )

    if anomaly_column is None:
        return result

    anomaly = (
        df[anomaly_column]
        .fillna("")
        .astype(str)
        .str.upper()
        .str.strip()
    )

    # NONE_DETECTED is explicitly a healthy classification.
    normal_values = {
        "",
        "NONE",
        "NONE_DETECTED",
        "NO_ANOMALY",
        "NORMAL",
        "N/A",
        "NO_ISSUE",
    }

    unknown_values = {
        "UNKNOWN",
        "NOT_ASSESSED",
        "UNCLASSIFIED",
        "NOT_AVAILABLE",
    }

    result["none_detected"] = int(
        anomaly.isin(normal_values - {""}).sum()
    )

    result["unclassified"] = int(
        anomaly.isin(unknown_values).sum()
    )

    # Count only actual non-empty, non-normal, classified labels.
    result["anomalies"] = int(
        (
            ~anomaly.isin(normal_values | unknown_values)
        ).sum()
    )

    return result


# =============================================================================
# 8. TABLE HELPERS
# =============================================================================

def clean_table(df, max_rows=150):

    if df is None or df.empty:
        return pd.DataFrame()

    result = df.copy()

    hidden_tokens = (
        "raw_payload",
        "raw_event",
        "raw_values",
        "raw_period",
        "cloud_layers",
        "event_id",
    )

    hidden = [
        column
        for column in result.columns
        if any(
            token in str(column).lower()
            for token in hidden_tokens
        )
    ]

    return result.drop(
        columns=hidden,
        errors="ignore",
    ).head(max_rows)


def render_table(df, max_rows=150):

    if df is None or df.empty:
        st.info("No records are available.")
        return

    st.dataframe(
        clean_table(df, max_rows),
        use_container_width=True,
        hide_index=True,
    )


def render_flight_table(df, title):

    st.markdown(f"### {title}")

    if df is None or df.empty:
        st.info("No flight records are available.")
        return

    preferred = [
        "flight_iata",
        "flight_number",
        "airline_name",
        "dep_iata",
        "arr_iata",
        "flight_status",
        "flight_phase",
        "delay_status",
        "dep_delay",
        "arr_delay",
        "is_blr_route",
        "telemetry_quality",
        "telemetry_anomaly",
        "source_observed_at",
        "processed_at",
    ]

    columns = []

    for candidate in preferred:

        actual = find_column(
            df,
            [candidate],
        )

        if actual and actual not in columns:
            columns.append(actual)

    if not columns:
        render_table(df)
        return

    frame = df[columns].copy().head(200)

    for column in frame.columns:

        if pd.api.types.is_datetime64_any_dtype(frame[column]):

            frame[column] = (
                pd.to_datetime(
                    frame[column],
                    utc=True,
                    errors="coerce",
                )
                .dt.tz_convert("Asia/Kolkata")
                .dt.strftime("%d %b %H:%M:%S IST")
            )

    st.dataframe(
        frame,
        use_container_width=True,
        hide_index=True,
    )


# =============================================================================
# 9. CHARTS
# =============================================================================

def render_distribution(
    df,
    candidates,
    title,
    height=300,
):

    column = find_column(
        df,
        candidates,
    )

    if df is None or df.empty or column is None:
        st.info(f"{title}: category data is unavailable.")
        return

    counts = (
        df[column]
        .fillna("Unknown")
        .astype(str)
        .value_counts()
        .head(12)
    )

    chart_data = pd.DataFrame(
        {
            "Category": counts.index,
            "Records": counts.values,
        }
    )

    figure = px.bar(
        chart_data,
        x="Category",
        y="Records",
        color="Category",
        title=title,
        template="plotly_white",
    )

    figure.update_layout(
        height=height,
        showlegend=False,
        margin=dict(l=12, r=12, t=50, b=12),
        xaxis_title=None,
    )

    st.plotly_chart(
        figure,
        use_container_width=True,
    )


def render_flight_routes(df):

    if df is None or df.empty:
        return

    departure = find_column(
        df,
        ["dep_iata", "departure_iata", "origin_iata"],
    )

    arrival = find_column(
        df,
        ["arr_iata", "arrival_iata", "destination_iata"],
    )

    if not departure or not arrival:
        st.info("Route codes are unavailable in this view.")
        return

    frame = df[
        [departure, arrival]
    ].dropna().copy()

    if frame.empty:
        return

    frame["Route"] = (
        frame[departure].astype(str).str.upper()
        + " → "
        + frame[arrival].astype(str).str.upper()
    )

    counts = (
        frame["Route"]
        .value_counts()
        .head(10)
        .rename_axis("Route")
        .reset_index(name="Flights")
    )

    figure = px.bar(
        counts,
        x="Flights",
        y="Route",
        orientation="h",
        title="Most represented routes in current feed",
        template="plotly_white",
    )

    figure.update_layout(
        height=330,
        margin=dict(l=12, r=12, t=50, b=12),
        yaxis={"categoryorder": "total ascending"},
    )

    st.plotly_chart(
        figure,
        use_container_width=True,
    )


# =============================================================================
# 10. AIRCRAFT MAP
# =============================================================================

def aircraft_map(
    positions,
    live_positions,
    height=520,
):

    if positions is None or positions.empty:
        st.info("No aircraft positions are available.")
        return

    latitude_column = find_column(
        positions,
        ["latitude", "lat"],
    )

    longitude_column = find_column(
        positions,
        ["longitude", "lon", "lng"],
    )

    if not latitude_column or not longitude_column:
        st.warning("Latitude/longitude fields are unavailable.")
        return

    points = positions.copy()

    points["latitude"] = pd.to_numeric(
        points[latitude_column],
        errors="coerce",
    )

    points["longitude"] = pd.to_numeric(
        points[longitude_column],
        errors="coerce",
    )

    points = points.dropna(
        subset=["latitude", "longitude"]
    )

    points = points[
        points["latitude"].between(-90, 90)
        & points["longitude"].between(-180, 180)
    ]

    if points.empty:
        st.info("No aircraft have valid map coordinates.")
        return

    fresh_column = find_column(
        points,
        ["position_is_fresh", "is_fresh"],
    )

    if fresh_column:

        points["_fresh"] = truth_mask(
            points[fresh_column]
        )

    else:

        icao_column = find_column(
            points,
            ["icao24", "icao"],
        )

        live_column = find_column(
            live_positions,
            ["icao24", "icao"],
        )

        live_ids = set()

        if (
            live_positions is not None
            and not live_positions.empty
            and live_column
        ):

            live_ids = set(
                live_positions[live_column]
                .dropna()
                .astype(str)
                .str.lower()
            )

        points["_fresh"] = (
            points[icao_column]
            .astype(str)
            .str.lower()
            .isin(live_ids)
            if icao_column
            else False
        )

    points["_color"] = points["_fresh"].apply(
        lambda fresh: (
            [16, 185, 129, 225]
            if fresh
            else [245, 158, 11, 210]
        )
    )

    callsign = find_column(points, ["callsign"])
    icao = find_column(points, ["icao24"])
    aircraft_type = find_column(points, ["aircraft_type"])
    altitude = find_column(points, ["altitude_baro_ft"])
    speed = find_column(points, ["ground_speed_kt"])
    age = find_column(
        points,
        ["live_position_age_seconds", "position_age_seconds"],
    )

    points["_callsign"] = (
        points[callsign].fillna("Unknown")
        if callsign else "Unknown"
    )

    points["_icao"] = (
        points[icao].fillna("—")
        if icao else "—"
    )

    points["_type"] = (
        points[aircraft_type].fillna("—")
        if aircraft_type else "—"
    )

    points["_altitude"] = (
        points[altitude]
        if altitude else None
    )

    points["_speed"] = (
        points[speed]
        if speed else None
    )

    points["_age"] = (
        points[age]
        if age else None
    )

    airport_lat = float(
        getattr(config, "AIRPORT_LAT", 13.1986)
    )

    airport_lon = float(
        getattr(config, "AIRPORT_LON", 77.7066)
    )

    aircraft_layer = pdk.Layer(
        "ScatterplotLayer",
        data=points,
        get_position="[longitude, latitude]",
        get_fill_color="_color",
        get_line_color=[15, 23, 42, 190],
        get_radius=4800,
        radius_min_pixels=4,
        radius_max_pixels=14,
        stroked=True,
        filled=True,
        pickable=True,
        auto_highlight=True,
    )

    airport_frame = pd.DataFrame(
        [{
            "latitude": airport_lat,
            "longitude": airport_lon,
        }]
    )

    airport_layer = pdk.Layer(
        "ScatterplotLayer",
        data=airport_frame,
        get_position="[longitude, latitude]",
        get_fill_color=[37, 99, 235, 245],
        get_line_color=[255, 255, 255, 255],
        get_radius=9000,
        radius_min_pixels=7,
        stroked=True,
        pickable=True,
    )

    view_state = pdk.ViewState(
        latitude=airport_lat,
        longitude=airport_lon,
        zoom=6.1,
        pitch=25,
        bearing=0,
    )

    tooltip = {
        "html": (
            "<b>{_callsign}</b><br/>"
            "ICAO24: {_icao}<br/>"
            "Type: {_type}<br/>"
            "Altitude: {_altitude} ft<br/>"
            "Speed: {_speed} kt<br/>"
            "Position age: {_age} sec<br/>"
            "Fresh: {_fresh}"
        ),
        "style": {
            "backgroundColor": "#10243a",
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

    fresh_count = int(points["_fresh"].sum())
    stale_count = len(points) - fresh_count

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Fresh aircraft positions",
        fresh_count,
    )

    c2.metric(
        "Stale / last-known",
        stale_count,
    )

    c3.metric(
        "Aircraft on map",
        len(points),
    )

    st.caption(
        "Green = fresh according to the database freshness rule. "
        "Amber = last-known position, not currently considered live."
    )


# =============================================================================
# 11. WEATHER INTELLIGENCE
# =============================================================================

def render_weather_cards(metar, model):

    st.markdown("## Airport weather intelligence")

    left, right = st.columns(2, gap="large")

    with left:

        st.markdown("### Observed airport weather · METAR")

        if metar is None or metar.empty:

            st.info("No METAR observation is available.")

        else:

            row = metar.iloc[0]

            a, b, c = st.columns(3)

            a.metric(
                "Temperature",
                format_number(
                    row.get("temperature_c"),
                    1,
                    " °C",
                ),
            )

            b.metric(
                "Flight category",
                str(
                    safe_value(
                        row.get("flight_category"),
                        "Unknown",
                    )
                ),
            )

            c.metric(
                "Wind speed",
                format_number(
                    row.get("wind_speed_kt"),
                    0,
                    " kt",
                ),
            )

            visibility = safe_value(
                row.get("visibility_raw"),
                row.get("visibility_km"),
            )

            st.caption(
                f"Visibility: {visibility if visibility is not None else '—'} "
                f"(source units) · "
                f"Wind direction: {format_number(row.get('wind_direction_deg'), 0, '°')} · "
                f"Gust: {format_number(row.get('wind_gust_kt'), 0, ' kt')}"
            )

            st.caption(
                "Observation: "
                + format_timestamp(
                    row.get(
                        "observation_time",
                        row.get("observed_at"),
                    )
                )
            )

    with right:

        st.markdown("### Numerical model · Open-Meteo")

        if model is None or model.empty:

            st.info("No Open-Meteo model snapshot is available.")

        else:

            row = model.iloc[0]

            a, b, c = st.columns(3)

            a.metric(
                "Temperature",
                format_number(
                    row.get("temperature_c"),
                    1,
                    " °C",
                ),
            )

            b.metric(
                "Relative humidity",
                format_number(
                    row.get("relative_humidity_pct"),
                    0,
                    "%",
                ),
            )

            c.metric(
                "Wind speed",
                format_number(
                    row.get("wind_speed_kmh"),
                    1,
                    " km/h",
                ),
            )

            st.caption(
                f"Cloud cover: {format_number(row.get('cloud_cover_pct'), 0, '%')} · "
                f"Gust: {format_number(row.get('wind_gust_kmh'), 1, ' km/h')} · "
                f"Model time: {format_timestamp(row.get('model_time'))}"
            )

    st.caption(
        "METAR is an airport observation. Open-Meteo is a numerical "
        "weather model snapshot. These are different data products."
    )


def render_hourly_forecast(hourly):

    st.markdown("### Hourly weather forecast")

    if hourly is None or hourly.empty:
        st.info("No hourly forecast data is available.")
        return

    time_column = find_column(
        hourly,
        ["forecast_time", "time", "valid_time"],
    )

    temperature_column = find_column(
        hourly,
        ["temperature_c", "temperature_2m"],
    )

    rain_column = find_column(
        hourly,
        [
            "precipitation_prob_pct",
            "precipitation_probability",
        ],
    )

    wind_column = find_column(
        hourly,
        ["wind_speed_kmh", "wind_speed_10m"],
    )

    if not time_column:
        st.info("Forecast time column is unavailable.")
        return

    frame = hourly.copy()

    frame[time_column] = (
        pd.to_datetime(
            frame[time_column],
            utc=True,
            errors="coerce",
        )
        .dt.tz_convert("Asia/Kolkata")
    )

    frame = frame.dropna(
        subset=[time_column]
    ).sort_values(time_column)

    if frame.empty:
        st.info("No valid forecast timestamps.")
        return

    left, right = st.columns(
        [1.6, 1],
        gap="large",
    )

    with left:

        if temperature_column:

            figure = px.line(
                frame,
                x=time_column,
                y=temperature_column,
                markers=True,
                title="Temperature outlook",
                labels={
                    time_column: "Time (IST)",
                    temperature_column: "Temperature (°C)",
                },
                template="plotly_white",
            )

            figure.update_layout(height=320)

            st.plotly_chart(
                figure,
                use_container_width=True,
            )

        else:

            st.info("Temperature forecast is unavailable.")

    with right:

        if rain_column:

            figure = px.bar(
                frame,
                x=time_column,
                y=rain_column,
                title="Precipitation probability",
                labels={
                    time_column: "Time (IST)",
                    rain_column: "Probability (%)",
                },
                template="plotly_white",
            )

            figure.update_layout(height=320)

            st.plotly_chart(
                figure,
                use_container_width=True,
            )

        elif wind_column:

            figure = px.line(
                frame,
                x=time_column,
                y=wind_column,
                markers=True,
                title="Wind outlook",
                labels={
                    time_column: "Time (IST)",
                    wind_column: "Wind speed (km/h)",
                },
                template="plotly_white",
            )

            figure.update_layout(height=320)

            st.plotly_chart(
                figure,
                use_container_width=True,
            )

        else:

            st.info(
                "Precipitation probability and wind speed are unavailable."
            )


def render_taf(taf):

    st.markdown("### Airport forecast · TAF")

    if taf is None or taf.empty:
        st.info("No TAF forecast periods are available.")
        return

    frame = taf.copy()

    for column in ["valid_from", "valid_to"]:

        if column in frame.columns:

            frame[column] = (
                pd.to_datetime(
                    frame[column],
                    utc=True,
                    errors="coerce",
                )
                .dt.tz_convert("Asia/Kolkata")
                .dt.strftime("%d %b %H:%M IST")
            )

    if "visibility_sm" in frame.columns:

        frame["visibility_km"] = (
            pd.to_numeric(
                frame["visibility_sm"],
                errors="coerce",
            ) * 1.60934
        ).round(2)

    preferred = [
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
        column
        for column in preferred
        if column in frame.columns
    ]

    render_table(
        frame[columns] if columns else frame,
        30,
    )


# =============================================================================
# 12. DATA SOURCE HEALTH
# =============================================================================

def latest_timestamp(df, candidates):

    if df is None or df.empty:
        return None

    column = find_column(
        df,
        candidates,
    )

    if not column:
        return None

    values = pd.to_datetime(
        df[column],
        utc=True,
        errors="coerce",
    ).dropna()

    return values.max() if not values.empty else None


def render_source_health(data):

    st.markdown("## Data source health and freshness")

    definitions = [
        (
            "Flight feed · AviationStack",
            "operational_flights",
            [
                "ingested_at",
                "processed_at",
                "source_snapshot_at",
                "source_observed_at",
            ],
        ),
        (
            "Aircraft positions · ADS-B",
            "adsb_positions",
            [
                "updated_at",
                "last_message_at",
                "position_observed_at",
            ],
        ),
        (
            "Airport observation · METAR",
            "metar",
            [
                "ingested_at",
                "observation_time",
                "observed_at",
            ],
        ),
        (
            "Numerical model · Open-Meteo",
            "model",
            [
                "ingested_at",
                "retrieved_at",
                "model_time",
            ],
        ),
        (
            "Airport forecast · TAF",
            "taf",
            [
                "ingested_at",
                "issued_at",
                "observation_time",
            ],
        ),
        (
            "Hourly forecast",
            "hourly",
            [
                "ingested_at",
                "retrieved_at",
                "forecast_time",
            ],
        ),
    ]

    live, _ = dataset(
        data,
        "adsb_live_map",
    )

    rows = []

    for label, key, timestamp_candidates in definitions:

        frame, error = dataset(
            data,
            key,
        )

        count = len(frame) if frame is not None else 0

        timestamp = latest_timestamp(
            frame,
            timestamp_candidates,
        )

        if error:
            status = "Query error"

        elif count == 0:
            status = "No records"

        elif key == "adsb_positions":
            status = f"{len(live)} fresh / {count} latest"

        else:
            status = "Available"

        rows.append(
            {
                "Source": label,
                "Records": count,
                "Latest timestamp (IST)": (
                    format_timestamp(timestamp)
                    if timestamp is not None
                    else "Not exposed by view"
                ),
                "Status": status,
            }
        )

    st.dataframe(
        pd.DataFrame(rows),
        use_container_width=True,
        hide_index=True,
    )

    st.caption(
        "ADS-B freshness is evaluated using the database live-position view. "
        "Other sources are not assigned an invented freshness threshold."
    )


def show_errors(data):

    errors = [
        (VIEWS[key], error)
        for key, (_, error) in data.items()
        if error
    ]

    if errors:

        with st.expander(
            f"Database / view issues ({len(errors)})",
            expanded=False,
        ):

            for name, error in errors:
                st.warning(f"{name}: {error}")


# =============================================================================
# 13. PUBLIC DASHBOARD
# =============================================================================

def render_public_dashboard(data):

    flights, flight_error = dataset(
        data,
        "public_flights",
    )

    # The public flight board does not expose flight_phase.
    # Use the operational view for phase analytics.
    phase_flights, phase_error = dataset(
        data,
        "operational_flights",
    )

    positions, adsb_error = dataset(
        data,
        "adsb_positions",
    )

    live, live_error = dataset(
        data,
        "adsb_live_map",
    )

    metar, metar_error = dataset(
        data,
        "metar",
    )

    model, model_error = dataset(
        data,
        "model",
    )

    hourly, hourly_error = dataset(
        data,
        "hourly",
    )

    st.markdown(
        """
        <div class="ap-hero">
          <div class="eyebrow">
            Bengaluru International Airport · BLR / VOBL
          </div>
          <h1>AeroPulse Airport Intelligence</h1>
          <p>
            Flight information, aircraft activity and airport weather
            in one live information platform.
          </p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    flight = flight_metrics(flights)

    aircraft = freshness_metrics(
        positions,
        live,
    )

    c1, c2, c3, c4, c5, c6 = st.columns(6)

    c1.metric(
        "Flights in feed",
        flight["total"],
    )

    c2.metric(
        "BLR-route flags",
        (
            flight["blr"]
            if flight["blr"] is not None
            else "N/A"
        ),
    )

    c3.metric(
        "Delayed flights",
        flight["delayed"],
    )

    c4.metric(
        "On-time / scheduled",
        flight["on_time"],
    )

    c5.metric(
        "Fresh aircraft",
        aircraft["fresh"],
    )

    c6.metric(
        "Stale / last-known",
        aircraft["stale"],
    )

    st.caption(
        "The flight feed may include international flights. "
        "BLR-route flags count only records classified as BLR-linked "
        "by the project data. A zero does not mean Bengaluru airport "
        "has no real-world flights."
    )

    st.divider()

    render_weather_cards(
        metar,
        model,
    )

    st.divider()

    left, right = st.columns(
        [1.45, 1],
        gap="large",
    )

    with left:

        st.markdown(
            "## Aircraft activity around Bengaluru"
        )

        aircraft_map(
            positions,
            live,
            height=500,
        )

    with right:

        # This chart is delay classification, not generic flight status.
        render_distribution(
            flights,
            ["delay_status"],
            "Flight delay classification",
        )

        render_hourly_forecast(
            hourly
        )

    st.divider()

    chart_left, chart_right = st.columns(2, gap="large")

    with chart_left:

        # Correct source: operational view contains flight_phase.
        render_distribution(
            phase_flights,
            ["flight_phase"],
            "Flight phase · Current operational state",
        )

    with chart_right:

        render_flight_routes(
            flights
        )

    st.divider()

    render_flight_table(
        flights,
        "Flight information board",
    )

    for name, error in [
        ("Flights", flight_error),
        ("Flight phase data", phase_error),
        ("ADS-B positions", adsb_error),
        ("ADS-B live map", live_error),
        ("METAR", metar_error),
        ("Open-Meteo", model_error),
        ("Hourly forecast", hourly_error),
    ]:

        if error:
            st.warning(f"{name}: {error}")


# =============================================================================
# 14. OPERATIONAL CONTROL DASHBOARD
# =============================================================================

def render_alerts(alerts):

    st.markdown("### Alert records and exceptions")

    if alerts is None or alerts.empty:

        st.success(
            "No alert records are currently present in the alerts view."
        )

        return

    metrics = alert_metrics(alerts)

    a, b, c, d = st.columns(4)

    a.metric(
        "Alert records in view",
        metrics["total"],
    )

    b.metric(
        "Critical",
        metrics["critical"],
    )

    c.metric(
        "High",
        metrics["high"],
    )

    d.metric(
        "Warning / medium",
        metrics["warning"],
    )

    severity_column = find_column(
        alerts,
        ["severity", "alert_severity", "priority"],
    )

    if severity_column:

        render_distribution(
            alerts,
            [severity_column],
            "Alert severity distribution",
            250,
        )

    render_table(
        alerts,
        150,
    )

    st.caption(
        "These are records returned by the alerts view. "
        "Their count should not automatically be interpreted as "
        "the number of currently active incidents."
    )


def render_operations_dashboard(data):

    flights, flight_error = dataset(
        data,
        "operational_flights",
    )

    summary, summary_error = dataset(
        data,
        "operational_summary",
    )

    alerts, alerts_error = dataset(
        data,
        "alerts",
    )

    positions, adsb_error = dataset(
        data,
        "adsb_positions",
    )

    live, live_error = dataset(
        data,
        "adsb_live_map",
    )

    fleet, fleet_error = dataset(
        data,
        "adsb_summary",
    )

    metar, metar_error = dataset(
        data,
        "metar",
    )

    model, model_error = dataset(
        data,
        "model",
    )

    hourly, hourly_error = dataset(
        data,
        "hourly",
    )

    taf, taf_error = dataset(
        data,
        "taf",
    )

    st.markdown(
        """
        <div class="ap-hero">
          <div class="eyebrow">
            AeroPulse · Operational view
          </div>
          <h1>Airport Operations Center</h1>
          <p>
            Flight monitoring · Aircraft surveillance · Delay intelligence ·
            Weather awareness · Data quality.
          </p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    flight = flight_metrics(flights)

    aircraft = freshness_metrics(
        positions,
        live,
    )

    telemetry = telemetry_metrics(
        flights
    )

    alerts_kpi = alert_metrics(
        alerts
    )

    airborne = first_value(
        fleet,
        ["airborne_aircraft", "airborne_count"],
    )

    ground = first_value(
        fleet,
        ["ground_aircraft", "ground_count"],
    )

    if (
        airborne is None
        and positions is not None
        and not positions.empty
    ):

        ground_column = find_column(
            positions,
            ["is_on_ground"],
        )

        if ground_column:

            on_ground = truth_mask(
                positions[ground_column]
            )

            airborne = int(
                (~on_ground).sum()
            )

            ground = int(
                on_ground.sum()
            )

    st.markdown(
        '<div class="ap-section">Operational performance</div>',
        unsafe_allow_html=True,
    )

    c1, c2, c3, c4, c5, c6 = st.columns(6)

    c1.metric(
        "Flights monitored",
        flight["total"],
    )

    c2.metric(
        "BLR-route flags",
        (
            flight["blr"]
            if flight["blr"] is not None
            else "N/A"
        ),
    )

    c3.metric(
        "Delayed flights",
        flight["delayed"],
        (
            f"{100 * flight['delayed'] / flight['total']:.1f}% of feed"
            if flight["total"]
            else None
        ),
    )

    c4.metric(
        "On-time / scheduled",
        flight["on_time"],
    )

    c5.metric(
        "Fresh aircraft",
        aircraft["fresh"],
        (
            f"{aircraft['fresh_pct']:.1f}% of latest positions"
            if aircraft["total"]
            else None
        ),
    )

    c6.metric(
        "Alert records",
        alerts_kpi["total"],
        (
            f"{alerts_kpi['critical']} critical · "
            f"{alerts_kpi['high']} high"
            if alerts_kpi["critical"] or alerts_kpi["high"]
            else None
        ),
    )

    d1, d2, d3, d4, d5 = st.columns(5)

    d1.metric(
        "Airborne aircraft",
        format_number(airborne),
    )

    d2.metric(
        "Ground aircraft",
        format_number(ground),
    )

    d3.metric(
        "Mean reported delay value",
        format_number(
            flight["avg_delay"],
            1,
            " min",
        ),
    )

    d4.metric(
        "Complete telemetry",
        format_number(
            telemetry["complete_pct"],
            1,
            "%",
        ),
    )

    d5.metric(
        "Detected telemetry anomalies",
        telemetry["anomalies"],
    )

    st.caption(
        "Mean reported delay is the arithmetic mean of the available "
        "departure and arrival delay fields. It is not a per-flight mean. "
        "Telemetry anomaly counts exclude NONE_DETECTED and other "
        "normal or unclassified labels."
    )

    # Correct handling for the verified NONE_DETECTED classification.
    if telemetry["anomalies"] == 0:

        st.success(
            f"Telemetry healthy: {telemetry['none_detected']} records "
            "classified as NONE_DETECTED · 0 anomalies detected."
        )

    else:

        st.warning(
            f"{telemetry['anomalies']} records have classified "
            "telemetry anomalies. Review the operational flight table."
        )

    if telemetry["unclassified"]:

        st.info(
            f"{telemetry['unclassified']} telemetry records are "
            "unclassified or not assessed. They are not counted as "
            "detected anomalies."
        )

    if fleet_error:
        st.warning(f"ADS-B fleet summary: {fleet_error}")

    st.divider()

    st.markdown("## Aircraft surveillance")

    aircraft_map(
        positions,
        live,
        height=560,
    )

    st.divider()

    st.markdown("## Flight operations and data quality")

    chart1, chart2, chart3 = st.columns(3, gap="large")

    with chart1:

        render_distribution(
            flights,
            ["flight_phase"],
            "Flight phase distribution",
        )

    with chart2:

        render_distribution(
            flights,
            ["delay_status"],
            "Delay classification",
        )

    with chart3:

        render_distribution(
            flights,
            ["telemetry_quality"],
            "Telemetry quality distribution",
        )

    if telemetry["complete_pct"] is not None:

        st.progress(
            min(
                max(telemetry["complete_pct"] / 100, 0.0),
                1.0,
            ),
            text=(
                f"Complete telemetry: {telemetry['complete']} of "
                f"{telemetry['complete'] + telemetry['incomplete']} "
                f"records ({telemetry['complete_pct']:.1f}%)"
            ),
        )

    left, right = st.columns(
        [1.5, 1],
        gap="large",
    )

    with left:

        render_flight_table(
            flights,
            "Operational flight monitor",
        )

    with right:

        st.markdown("### Operational summary")

        render_table(
            summary,
            50,
        )

    st.divider()

    render_alerts(
        alerts
    )

    st.divider()

    render_weather_cards(
        metar,
        model,
    )

    render_taf(
        taf
    )

    render_hourly_forecast(
        hourly
    )

    st.divider()

    render_source_health(
        data
    )

    for name, error in [
        ("Operational flights", flight_error),
        ("Operational summary", summary_error),
        ("Alerts", alerts_error),
        ("ADS-B positions", adsb_error),
        ("ADS-B live map", live_error),
        ("METAR", metar_error),
        ("Open-Meteo", model_error),
        ("Hourly forecast", hourly_error),
        ("TAF", taf_error),
    ]:

        if error:
            st.warning(f"{name}: {error}")


# =============================================================================
# 15. AUTOMATIC DASHBOARD REFRESH
# =============================================================================

@st.fragment(run_every="60s")
def render_live_dashboard(page):

    data = load_all_data()

    current_time = datetime.now().astimezone().strftime(
        "%d %b %Y · %I:%M:%S %p %Z"
    )

    left, right = st.columns([3, 1])

    with left:
        st.caption(
            f"Last dashboard refresh: {current_time}"
        )

    with right:
        st.caption(
            "↻ Automatic refresh · 60 seconds"
        )

    if page == "General Public":

        render_public_dashboard(data)

    else:

        render_operations_dashboard(data)

    show_errors(data)

    st.divider()

    st.caption(
        "AeroPulse is an academic flight and weather intelligence "
        "dashboard. It is not an official air traffic control, airline "
        "dispatch or aviation safety system. "
        "Data sources: AviationStack, ADS-B.lol, AviationWeather.gov "
        "and Open-Meteo. Open-Meteo attribution: open-meteo.com."
    )


# =============================================================================
# 16. APPLICATION ENTRY POINT
# =============================================================================

def main():

    st.sidebar.markdown(
        """
        <div style="padding:8px 0 18px 0">
          <div style="font-size:1.45rem;font-weight:850">
            ✈️ AeroPulse
          </div>
          <div style="font-size:.72rem;color:gray;letter-spacing:.12em">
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
        "↻ Refresh dashboard now",
        use_container_width=True,
        type="primary",
    ):

        clear_dashboard_cache()
        st.rerun()

    st.sidebar.caption(
        "Automatic refresh: 60 sec · Database cache: 15 sec"
    )

    st.sidebar.divider()

    st.sidebar.markdown("**AIRPORT**")
    st.sidebar.caption("Bengaluru · BLR / VOBL")

    st.sidebar.markdown("**STREAMING ARCHITECTURE**")
    st.sidebar.caption(
        "AviationStack → Kafka → Flink → PostgreSQL"
    )
    st.sidebar.caption(
        "ADS-B / Weather → Kafka → PostgreSQL"
    )

    st.sidebar.markdown("**DATABASE**")
    st.sidebar.caption(
        str(
            config.POSTGRES_CONFIG.get(
                "dbname",
                "Configured database",
            )
        )
    )

    st.sidebar.divider()

    st.sidebar.caption(
        "AeroPulse · Realtime Analytics Assignment 4"
    )

    render_live_dashboard(page)


if __name__ == "__main__":
    main()
