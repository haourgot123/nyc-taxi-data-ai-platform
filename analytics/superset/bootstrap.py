"""Dashboards as code: create or update Superset objects through the REST API.

Run inside the superset container (has Python + requests):
    make superset-bootstrap

Idempotent: every object is looked up by a stable key (database name, schema+table,
chart name, dashboard slug) and updated in place, so re-running never duplicates.

Ratios (average fare, tip %, speed...) are defined once as dataset metrics computed from
the additive Gold measures, e.g. SUM(fare_sum) / SUM(trip_count), never averaged twice.

The demand forecast dashboard reads ml.demand_forecast, written by the demand-forecast
`predict` job (demand_forecast_predict DAG) after each Gold refresh.
"""

import json
import os
import sys

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = os.environ.get("SUPERSET_URL", "http://localhost:8088")
DATABASE_NAME = "NYC Taxi Lakehouse"
# Read-only Trino catalog (see infra/configs/trino); user name is informational only
SQLALCHEMY_URI = "trino://superset@trino:8080/lakehouse"
# Default schema of a dataset; a spec may set its own ("schema")
SCHEMA = "gold"

MONEY = "$,.0f"
MONEY_2 = "$,.2f"
INT = ",d"
PCT = ".1%"

# ---------------------------------------------------------------------------
# Datasets: Gold table -> saved metrics (name -> (SQL expression, d3 format, label))
# ---------------------------------------------------------------------------
DATASETS = {
    "kpi": {
        "table": "mart_kpi_daily",
        "metrics": {
            "trips": ("SUM(trip_count)", INT, "Trips"),
            "net_revenue": ("SUM(total_amount_sum)", MONEY, "Net revenue"),
            "avg_fare": ("SUM(fare_sum) / NULLIF(SUM(trip_count), 0)", MONEY_2, "Avg fare"),
            "refund_amount": ("SUM(refund_amount_sum)", MONEY, "Refunds"),
            "refund_count": ("SUM(refund_count)", INT, "Refund count"),
            "card_share": (
                "CAST(SUM(card_trip_count) AS DOUBLE) / NULLIF(SUM(trip_count), 0)",
                PCT,
                "Card payment share",
            ),
            "quarantined": ("SUM(quarantine_count)", INT, "Rejected rows"),
        },
    },
    "demand": {
        "table": "mart_demand_zone_hourly",
        "metrics": {
            "pickups": ("SUM(pickups)", INT, "Pickups"),
            "dropoffs": ("SUM(dropoffs)", INT, "Dropoffs"),
            "net_flow": ("SUM(net_flow)", INT, "Net flow (dropoffs - pickups)"),
        },
    },
    "revenue": {
        "table": "mart_revenue_breakdown_daily",
        "metrics": {
            "trips": ("SUM(trip_count)", INT, "Trips"),
            "fare": ("SUM(fare_sum)", MONEY, "Fare"),
            "extra": ("SUM(extra_sum)", MONEY, "Extra"),
            "tips": ("SUM(tip_sum)", MONEY, "Tips"),
            "tolls": ("SUM(tolls_sum)", MONEY, "Tolls"),
            "taxes_and_fees": (
                "SUM(mta_tax_sum + improvement_surcharge_sum + congestion_surcharge_sum"
                " + airport_fee_sum)",
                MONEY,
                "Taxes & fees",
            ),
            "net_revenue": ("SUM(total_amount_sum)", MONEY, "Net revenue"),
        },
    },
    "efficiency": {
        "table": "mart_trip_efficiency_hourly",
        "metrics": {
            "trips": ("SUM(trip_count)", INT, "Trips"),
            "avg_speed_mph": (
                "SUM(distance_sum) / NULLIF(SUM(duration_min_sum) / 60, 0)",
                ".1f",
                "Avg speed (mph)",
            ),
            "revenue_per_min": (
                "CAST(SUM(fare_sum) AS DOUBLE) / NULLIF(SUM(duration_min_sum), 0)",
                MONEY_2,
                "Fare per minute",
            ),
        },
    },
    "airport": {
        "table": "mart_airport_hourly",
        "metrics": {
            "trips": ("SUM(trip_count)", INT, "Trips"),
            "flat_rate_share": (
                "CAST(SUM(flat_rate_trip_count) AS DOUBLE) / NULLIF(SUM(trip_count), 0)",
                PCT,
                "JFK flat-rate share",
            ),
        },
    },
    "tips": {
        "table": "mart_tips_payment_daily",
        "metrics": {
            "trips": ("SUM(trip_count)", INT, "Trips"),
            "tip_pct": (
                "CAST(SUM(tip_sum) AS DOUBLE) / NULLIF(CAST(SUM(fare_sum) AS DOUBLE), 0)",
                PCT,
                "Tip % of fare",
            ),
        },
    },
    # ---- Map datasets (virtual: Gold marts joined with zone geometry) ----
    "zone_geo": {
        "table": "vw_zone_activity_geo",
        "sql": """
SELECT m.trip_date, m.trip_hour, z.location_id, z.borough, z.zone, z.boundary,
       SUM(m.pickups) AS pickups, SUM(m.dropoffs) AS dropoffs,
       SUM(m.net_flow) AS net_flow
FROM gold.mart_demand_zone_hourly m
JOIN gold.dim_zone z ON z.location_id = m.location_id
WHERE z.boundary IS NOT NULL
GROUP BY 1, 2, 3, 4, 5, 6
""",
        "metrics": {
            "pickups": ("SUM(pickups)", INT, "Pickups"),
            "net_flow": ("SUM(net_flow)", INT, "Net flow (dropoffs - pickups)"),
        },
    },
    "routes_geo": {
        "table": "vw_top_routes_geo",
        # Busiest 300 zone-to-zone routes (same-zone trips excluded: no arc to draw)
        "sql": """
SELECT f.pu_zone, f.do_zone, pz.borough AS pu_borough,
       pz.lat AS pu_lat, pz.lon AS pu_lon, dz.lat AS do_lat, dz.lon AS do_lon,
       SUM(f.trip_count) AS trips
FROM gold.mart_od_flows_daily f
JOIN gold.dim_zone pz ON pz.location_id = f.pu_location_id
JOIN gold.dim_zone dz ON dz.location_id = f.do_location_id
WHERE f.pu_location_id <> f.do_location_id
  AND pz.lat IS NOT NULL AND dz.lat IS NOT NULL
GROUP BY 1, 2, 3, 4, 5, 6, 7
ORDER BY trips DESC
LIMIT 300
""",
        "metrics": {"trips": ("SUM(trips)", INT, "Trips")},
    },
    # ---- Demand forecast (ml.demand_forecast) ----
    # The newest forecast run: every zone x the next 6 hours
    "forecast_latest": {
        "schema": "ml",
        "table": "vw_demand_forecast_latest",
        # hour_label sorts by horizon and shows the clock ("+1h (23:00)");
        # zone_rank = 1 for the zone with the most pickups over the 6 hours
        "sql": """
WITH latest AS (
  SELECT * FROM ml.demand_forecast
  WHERE origin = (SELECT max(origin) FROM ml.demand_forecast)
),
totals AS (SELECT zone, sum(forecast) AS total FROM latest GROUP BY zone)
SELECT f.zone, z.zone AS zone_name, z.borough, z.boundary,
       f.origin, f.horizon, f.target_hour,
       concat('+', CAST(f.horizon AS varchar), 'h (', format_datetime(f.target_hour, 'HH:mm'), ')')
         AS hour_label,
       f.forecast, f.model_version,
       row_number() OVER (PARTITION BY f.horizon ORDER BY t.total DESC, f.zone) AS zone_rank
FROM latest f
JOIN totals t ON t.zone = f.zone
JOIN gold.dim_zone z ON z.location_id = f.zone
""",
        "metrics": {
            "forecast_pickups": ("SUM(forecast)", INT, "Forecast pickups"),
            "zones": ("COUNT(DISTINCT zone)", INT, "Zones"),
            "forecast_6h": ("SUM(forecast)", INT, "Next 6 hours"),
            **{
                f"forecast_h{h}": (
                    f"SUM(CASE WHEN horizon = {h} THEN forecast END)",
                    INT,
                    "Next hour" if h == 1 else f"+{h}h",
                )
                for h in range(1, 7)
            },
        },
    },
    # Forecasts whose hour has happened, next to what happened, for the last 30 days.
    # A zone with no row in Gold had 0 pickups, unless the whole hour is missing (an
    # ingestion gap: not scored). Baseline = same zone and hour one week earlier
    "forecast_accuracy": {
        "schema": "ml",
        "table": "vw_demand_forecast_accuracy",
        "time_column": "target_hour",
        "sql": """
WITH actual AS (
  SELECT location_id AS zone,
         date_add('hour', trip_hour, CAST(trip_date AS timestamp)) AS hour, pickups
  FROM gold.mart_demand_zone_hourly
  WHERE location_id BETWEEN 1 AND 263
),
hours AS (SELECT DISTINCT hour FROM actual),
recent AS (
  SELECT * FROM ml.demand_forecast
  WHERE target_hour >= (SELECT max(target_hour) FROM ml.demand_forecast) - INTERVAL '30' DAY
    AND target_hour < (SELECT max(hour) FROM hours)
)
SELECT f.zone, z.zone AS zone_name, z.borough, f.origin, f.horizon, f.target_hour,
       f.model_version, f.forecast,
       coalesce(a.pickups, 0) AS actual,
       CASE WHEN lw.hour IS NOT NULL THEN coalesce(b.pickups, 0) END AS baseline_last_week
FROM recent f
JOIN hours h ON h.hour = f.target_hour
JOIN gold.dim_zone z ON z.location_id = f.zone
LEFT JOIN actual a ON a.zone = f.zone AND a.hour = f.target_hour
LEFT JOIN hours lw ON lw.hour = f.target_hour - INTERVAL '7' DAY
LEFT JOIN actual b ON b.zone = f.zone AND b.hour = f.target_hour - INTERVAL '7' DAY
""",
        "metrics": {
            "wape": (
                "SUM(ABS(forecast - actual)) / NULLIF(SUM(actual), 0)",
                PCT,
                "Model WAPE",
            ),
            "baseline_wape": (
                "CAST(SUM(ABS(baseline_last_week - actual)) AS DOUBLE)"
                " / NULLIF(SUM(CASE WHEN baseline_last_week IS NOT NULL THEN actual END), 0)",
                PCT,
                "Baseline WAPE",
            ),
            "bias": ("SUM(forecast) / NULLIF(SUM(actual), 0) - 1", "+.1%", "Bias"),
            "actual": ("SUM(actual)", INT, "Actual pickups"),
            "forecast": ("SUM(forecast)", INT, "Forecast pickups"),
        },
    },
    # One row per (zone, origin, horizon): run history and freshness
    "forecast_runs": {
        "schema": "ml",
        "table": "demand_forecast",
        "time_column": "origin",
        "metrics": {
            "origins": ("COUNT(DISTINCT origin)", INT, "Forecast runs (origins)"),
            "first_origin": ("MIN(origin)", None, "First origin"),
            "last_origin": ("MAX(origin)", None, "Last origin"),
        },
    },
}

NO_FILTER = {"time_range": "No filter", "adhoc_filters": []}
CARD_ONLY = {
    "clause": "WHERE",
    "expressionType": "SIMPLE",
    "subject": "payment_type_desc",
    "operator": "==",
    "comparator": "Credit card",
    "filterOptionName": "filter_card_only",
}


def big_number(metric, subheader=""):
    return "big_number_total", {
        "metric": metric,
        "subheader": subheader,
        "header_font_size": 0.4,
        "subheader_font_size": 0.15,
        "y_axis_format": "SMART_NUMBER",
    }


def daily_line(metrics, kind="echarts_timeseries_line", x_axis="trip_date", **extra):
    return kind, {
        "x_axis": x_axis,
        "time_grain_sqla": "P1D",
        "x_axis_time_format": "%b %d",
        "metrics": metrics,
        "groupby": [],
        "row_limit": 10000,
        "show_legend": True,
        **extra,
    }


def category_bar(x_axis, metric, limit, horizontal=False, filters=None, fmt="SMART_NUMBER"):
    return "echarts_timeseries_bar", {
        "x_axis": x_axis,
        "metrics": [metric],
        "groupby": [],
        # Sorting by the metric on a categorical axis also limits to the top N
        "x_axis_sort": metric,
        "x_axis_sort_asc": False,
        "row_limit": limit,
        "orientation": "horizontal" if horizontal else "vertical",
        "xAxisLabelRotation": 0 if horizontal else 45,
        "show_legend": False,
        "y_axis_format": fmt,
        "adhoc_filters": filters or [],
    }


def hourly_line(metric, groupby=None, fmt="SMART_NUMBER"):
    return "echarts_timeseries_line", {
        "x_axis": "trip_hour",
        "metrics": [metric],
        "groupby": groupby or [],
        "row_limit": 10000,
        "show_legend": bool(groupby),
        "y_axis_format": fmt,
    }


def ranked_table(metric, groupby, ascending, limit=15, extra_metrics=()):
    return "table", {
        "query_mode": "aggregate",
        "groupby": groupby,
        "metrics": [metric, *extra_metrics],
        "timeseries_limit_metric": metric,
        "order_desc": not ascending,
        "row_limit": limit,
        "server_page_length": limit,
    }


# Base map (needs MAPBOX_API_KEY in .env; without it the shapes render on a blank canvas)
MAP_STYLE = "mapbox://styles/mapbox/dark-v9"
NYC_VIEW = {"longitude": -73.94, "latitude": 40.71, "zoom": 9.7, "bearing": 0, "pitch": 0}
ZONE_MAP_VIEW = {**NYC_VIEW, "longitude": -73.84, "zoom": 9.45}


def zone_polygon_map(metric, color_scheme, break_points, hours=None):
    return "deck_polygon", {
        "line_column": "boundary",
        "line_type": "json",
        "reverse_long_lat": False,
        "metric": metric,
        "js_columns": ["zone", "borough"],
        "filled": True,
        "stroked": True,
        "extruded": False,
        "line_width": 1,
        "opacity": 85,
        # Click-to-filter widgets add an empty white panel over the map; not needed here
        "toggle_polygons": False,
        "table_filter": False,
        "linear_color_scheme": color_scheme,
        # Manual colour breaks: demand is very skewed (a few zones such as JFK dominate),
        # so equal-width buckets would paint almost every zone the same colour
        "break_points": [str(b) for b in break_points],
        # The legend panel masks a vertical strip below it: keep it on the right and
        # shift the city left (see ZONE_MAP_VIEW) so the strip falls on open water
        "legend_position": "tr",
        "fill_color_picker": {"r": 3, "g": 65, "b": 73, "a": 1},
        # Thin dark outlines: zones read as a continuous heat surface on the dark base map
        "stroke_color_picker": {"r": 20, "g": 20, "b": 20, "a": 1},
        "mapbox_style": MAP_STYLE,
        "viewport": ZONE_MAP_VIEW,
        "autozoom": False,
        "row_limit": 10000,
        "adhoc_filters": [hour_window(*hours)] if hours else [],
    }


def sql_filter(expression, name):
    return {
        "clause": "WHERE",
        "expressionType": "SQL",
        "sqlExpression": expression,
        "filterOptionName": f"filter_{name}",
    }


def hour_window(start, end):
    """Pickup-hour filter, e.g. (7, 9) = 07:00-09:59 New York time."""
    return {
        "clause": "WHERE",
        "expressionType": "SQL",
        "sqlExpression": f"trip_hour BETWEEN {start} AND {end}",
        "filterOptionName": f"filter_hours_{start}_{end}",
    }


def routes_arc_map():
    return "deck_arc", {
        "start_spatial": {"type": "latlong", "latCol": "pu_lat", "lonCol": "pu_lon"},
        "end_spatial": {"type": "latlong", "latCol": "do_lat", "lonCol": "do_lon"},
        # Arc colour = pickup borough
        "dimension": "pu_borough",
        "color_scheme": "supersetColors",
        "color_picker": {"r": 0, "g": 170, "b": 255, "a": 1},
        "target_color_picker": {"r": 255, "g": 140, "b": 0, "a": 1},
        "stroke_width": 2,
        "js_columns": ["pu_zone", "do_zone", "trips"],
        "legend_position": "tr",
        "mapbox_style": MAP_STYLE,
        # Tilted camera gives the arcs a 3D look
        "viewport": {
            "longitude": -73.91,
            "latitude": 40.72,
            "zoom": 10.9,
            "bearing": 0,
            "pitch": 40,
        },
        "autozoom": False,
        "row_limit": 300,
    }


# ---------------------------------------------------------------------------
# Charts: name -> (dataset key, (viz_type, params))
# ---------------------------------------------------------------------------
CHARTS = {
    # Overview
    "KPI · Trips": ("kpi", big_number("trips", "completed trips")),
    "KPI · Net revenue": ("kpi", big_number("net_revenue", "after refunds")),
    "KPI · Avg fare": ("kpi", big_number("avg_fare", "per trip")),
    "KPI · Refunds": ("kpi", big_number("refund_amount", "refunded / voided")),
    "Trips & net revenue per day": (
        "kpi",
        (
            "mixed_timeseries",
            {
                "x_axis": "trip_date",
                "time_grain_sqla": "P1D",
                "x_axis_time_format": "%b %d",
                "metrics": ["trips"],
                "groupby": [],
                "adhoc_filters": [],
                "seriesType": "bar",
                "metrics_b": ["net_revenue"],
                "groupby_b": [],
                "adhoc_filters_b": [],
                "seriesTypeB": "line",
                "yAxisIndex": 0,
                "yAxisIndexB": 1,
                "y_axis_format": "SMART_NUMBER",
                "y_axis_format_secondary": MONEY,
                "show_legend": True,
                "row_limit": 10000,
                "row_limit_b": 10000,
            },
        ),
    ),
    "Daily KPIs": (
        "kpi",
        (
            "table",
            {
                "query_mode": "aggregate",
                "groupby": ["trip_date"],
                "metrics": [
                    "trips",
                    "net_revenue",
                    "avg_fare",
                    "card_share",
                    "refund_count",
                    "quarantined",
                ],
                "timeseries_limit_metric": {
                    "expressionType": "SQL",
                    "sqlExpression": "MAX(trip_date)",
                    "label": "latest_day",
                },
                "order_desc": True,
                "row_limit": 1000,
                "server_page_length": 10,
                "table_timestamp_format": "%Y-%m-%d",
            },
        ),
    ),
    # Demand & dispatch
    "Pickups by hour and weekday": (
        "demand",
        (
            "heatmap_v2",
            {
                "x_axis": "trip_hour",
                "groupby": "day_of_week",
                "metric": "pickups",
                "linear_color_scheme": "blue_white_yellow",
                "normalize_across": "heatmap",
                "sort_x_axis": "alpha_asc",
                "sort_y_axis": "alpha_asc",
                "show_legend": True,
                "show_values": False,
                "y_axis_format": "SMART_NUMBER",
                "row_limit": 10000,
            },
        ),
    ),
    "Top 15 pickup zones": ("demand", category_bar("zone", "pickups", 15, horizontal=True)),
    "Zones where cabs pile up (net flow > 0)": (
        "demand",
        ranked_table(
            "net_flow", ["zone", "borough"], ascending=False, extra_metrics=("pickups", "dropoffs")
        ),
    ),
    "Zones short of cabs (net flow < 0)": (
        "demand",
        ranked_table(
            "net_flow", ["zone", "borough"], ascending=True, extra_metrics=("pickups", "dropoffs")
        ),
    ),
    "Airport trips by hour": ("airport", hourly_line("trips", ["airport_code", "direction"])),
    # Revenue & pricing
    "Revenue components per day": (
        "revenue",
        daily_line(
            ["fare", "extra", "tips", "tolls", "taxes_and_fees"],
            kind="echarts_timeseries_bar",
            stack="Stack",
            y_axis_format=MONEY,
        ),
    ),
    "Payment mix (trips)": (
        "revenue",
        (
            "pie",
            {
                "groupby": ["payment_type_desc"],
                "metric": "trips",
                "row_limit": 10,
                "donut": True,
                "show_labels": True,
                "label_type": "key_percent",
                "show_legend": True,
            },
        ),
    ),
    "Average speed by hour (mph)": ("efficiency", hourly_line("avg_speed_mph", fmt=".1f")),
    "Fare per minute by hour": ("efficiency", hourly_line("revenue_per_min", fmt=MONEY_2)),
    # Maps
    # Heat maps (yellow = few pickups, dark red = many); breaks follow each window's
    # distribution so busy and quiet zones both stay distinguishable
    "Map · Pickups 7-10 AM": (
        "zone_geo",
        zone_polygon_map(
            "pickups", "schemeYlOrRd", [0, 3, 10, 20, 70, 425, 1700, 3700], hours=(7, 9)
        ),
    ),
    "Map · Pickups 5-8 PM": (
        "zone_geo",
        zone_polygon_map(
            "pickups", "schemeYlOrRd", [0, 1, 3, 10, 65, 860, 3100, 7000], hours=(17, 19)
        ),
    ),
    "Map · Pickups by zone": (
        "zone_geo",
        zone_polygon_map("pickups", "schemeYlOrRd", [0, 15, 40, 110, 460, 4600, 16000, 40000]),
    ),
    "Map · Net flow by zone": (
        "zone_geo",
        zone_polygon_map(
            "net_flow", "red_yellow_blue", [-31000, -5000, -1000, -100, 100, 1000, 2500, 4000]
        ),
    ),
    "Map · Top 300 routes": ("routes_geo", routes_arc_map()),
    "Card tip % by borough": (
        "tips",
        category_bar("pu_borough", "tip_pct", 10, filters=[CARD_ONLY], fmt=PCT),
    ),
    # Demand forecast · where cars will be needed (newest run)
    "Forecast · Next hour": ("forecast_latest", big_number("forecast_h1", "pickups, whole city")),
    "Forecast · Next 6 hours": (
        "forecast_latest",
        big_number("forecast_6h", "pickups, whole city"),
    ),
    "Latest forecast run": (
        "forecast_latest",
        (
            "table",
            {
                "query_mode": "aggregate",
                "groupby": ["origin", "model_version"],
                "metrics": ["zones", "forecast_6h"],
                "row_limit": 1,
                "table_timestamp_format": "%Y-%m-%d %H:%M",
            },
        ),
    ),
    # Magnitude by zone: one sequential hue, the same as the heatmap next to it
    "Map · Forecast pickups, next 6 hours": (
        "forecast_latest",
        zone_polygon_map("forecast_6h", "schemeYlOrRd", [0, 5, 20, 50, 150, 400, 900, 1800]),
    ),
    # When each busy zone peaks: colour is scaled per zone (row), so JFK does not wash out
    # every other zone; the cells keep the forecast pickups. Busiest zone on top
    "Top 20 zones: when each one peaks": (
        "forecast_latest",
        (
            "heatmap_v2",
            {
                "x_axis": "hour_label",
                "groupby": "zone_name",
                "metric": "forecast_pickups",
                "adhoc_filters": [sql_filter("zone_rank <= 20", "top_20")],
                "linear_color_scheme": "schemeYlOrRd",
                "normalize_across": "y",
                # Colour by rank within the row (the zone's own hours)
                "normalized": True,
                "sort_x_axis": "alpha_asc",
                # The y axis grows upwards: ascending puts the busiest zone at the top
                "sort_y_axis": "value_asc",
                "show_legend": False,
                "show_values": True,
                "y_axis_format": ",.0f",
                "row_limit": 1000,
            },
        ),
    ),
    # Demand forecast · can it be trusted? (hours that have happened, last 30 days)
    "Forecast · Model WAPE": (
        "forecast_accuracy",
        big_number("wape", "error of the model (lower is better)"),
    ),
    "Forecast · Baseline WAPE": (
        "forecast_accuracy",
        big_number("baseline_wape", "error of 'same hour last week'"),
    ),
    "Forecast · Bias": (
        "forecast_accuracy",
        big_number("bias", "forecast above (+) or below (-) actual"),
    ),
    "Actual vs forecast pickups, whole city (next-hour forecast)": (
        "forecast_accuracy",
        (
            "echarts_timeseries_line",
            {
                "x_axis": "target_hour",
                "time_grain_sqla": "PT1H",
                "x_axis_time_format": "%b %d %H:%M",
                "metrics": ["actual", "forecast"],
                "groupby": [],
                "adhoc_filters": [sql_filter("horizon = 1", "next_hour")],
                "row_limit": 10000,
                "show_legend": True,
                "y_axis_format": "SMART_NUMBER",
            },
        ),
    ),
    "WAPE per day: model vs same hour last week": (
        "forecast_accuracy",
        daily_line(["wape", "baseline_wape"], x_axis="target_hour", y_axis_format=PCT),
    ),
    # One series: the baseline does not depend on the horizon
    "Model WAPE by hours ahead": (
        "forecast_accuracy",
        (
            "echarts_timeseries_bar",
            {
                "x_axis": "horizon",
                "metrics": ["wape"],
                "groupby": [],
                "row_limit": 10,
                "show_legend": False,
                "y_axis_format": PCT,
                "x_axis_title": "hours ahead",
                "x_axis_title_margin": 30,
            },
        ),
    ),
    # A table, busiest first: a borough with few trips (Staten Island, EWR) has a large
    # relative error that matters little for dispatch
    "Accuracy by borough": (
        "forecast_accuracy",
        ranked_table(
            "actual", ["borough"], ascending=False, limit=10, extra_metrics=("wape", "bias")
        ),
    ),
    # When each registry version was the one making forecasts
    "Model versions in use": (
        "forecast_runs",
        (
            "table",
            {
                "query_mode": "aggregate",
                "groupby": ["model_version"],
                "metrics": ["first_origin", "last_origin", "origins"],
                "timeseries_limit_metric": "last_origin",
                "order_desc": True,
                "row_limit": 100,
                "table_timestamp_format": "%Y-%m-%d %H:%M",
            },
        ),
    ),
}
# The map has no shape for a zone without a boundary
CHARTS["Map · Forecast pickups, next 6 hours"][1][1]["adhoc_filters"] = [
    sql_filter("boundary IS NOT NULL", "has_boundary")
]

FORECAST_NOTE = (
    "**Demand forecast** · Expected valid pickups per zone for the next 1-6 hours, made "
    "by the `@champion` model after each Gold refresh (table `ml.demand_forecast`). "
    "WAPE = total absolute error / total pickups. Times are New York local time."
)

NOTE = (
    "**Demand forecast** · Expected valid pickups per zone for the next 1-6 hours, made "
    "with the `@champion` model after each Gold refresh (`ml.demand_forecast`). "
    "*Top*: the newest forecast run. *Below*: forecasts whose hour has passed, against what "
    "happened (last 30 days). WAPE = total absolute error / total pickups; the model must "
    "stay well below the same-hour-last-week baseline. Times are New York local time."
)

NOTE = (
    "**Notes** · Times are New York local time (pickup time). "
    "Revenue is net of refunds/voids. Weekday: 1 = Monday ... 7 = Sunday. "
    "Data refreshes when the Spark jobs run "
    "(`make spark-silver && make spark-gold`)."
)

# Dashboard rows: list of (chart name, width[, height]) with widths summing to 12, or a
# string for a section header
DASHBOARDS = {
    "nyc-taxi-overview": {
        "title": "NYC Taxi · Overview",
        "rows": [
            [
                ("KPI · Trips", 3),
                ("KPI · Net revenue", 3),
                ("KPI · Avg fare", 3),
                ("KPI · Refunds", 3),
            ],
            [("Trips & net revenue per day", 12)],
            [("Daily KPIs", 12)],
        ],
    },
    "nyc-taxi-demand": {
        "title": "NYC Taxi · Demand & Dispatch",
        "rows": [
            [("Pickups by hour and weekday", 7), ("Top 15 pickup zones", 5)],
            [
                ("Zones where cabs pile up (net flow > 0)", 6),
                ("Zones short of cabs (net flow < 0)", 6),
            ],
            [("Airport trips by hour", 12)],
        ],
    },
    "nyc-taxi-maps": {
        "title": "NYC Taxi · Maps",
        "rows": [
            [("Map · Pickups 7-10 AM", 6), ("Map · Pickups 5-8 PM", 6)],
            [("Map · Pickups by zone", 6), ("Map · Net flow by zone", 6)],
            [("Map · Top 300 routes", 12)],
        ],
    },
    "nyc-taxi-forecast": {
        "title": "NYC Taxi · Demand Forecast",
        "note": FORECAST_NOTE,
        # One colour per meaning across charts: blue = the model's output, orange = what
        # happened, aqua = the naive baseline (checked for colour-blind separation).
        # Keyed by metric name: series are coloured by name, labelled by verbose name
        "label_colors": {
            "forecast": "#257de0",
            "wape": "#257de0",
            "actual": "#f47230",
            "baseline_wape": "#00b894",
        },
        "rows": [
            "Where cars will be needed · newest forecast",
            [
                ("Forecast · Next hour", 3),
                ("Forecast · Next 6 hours", 3),
                ("Latest forecast run", 6, 25),
            ],
            [
                ("Map · Forecast pickups, next 6 hours", 5, 95),
                ("Top 20 zones: when each one peaks", 7, 95),
            ],
            "Can the forecast be trusted? · forecasts against what happened, last 30 days",
            [("Forecast · Model WAPE", 4), ("Forecast · Baseline WAPE", 4), ("Forecast · Bias", 4)],
            [("Actual vs forecast pickups, whole city (next-hour forecast)", 12)],
            [("WAPE per day: model vs same hour last week", 8), ("Model WAPE by hours ahead", 4)],
            [("Accuracy by borough", 6, 40), ("Model versions in use", 6, 40)],
        ],
    },
    "nyc-taxi-revenue": {
        "title": "NYC Taxi · Revenue & Pricing",
        "rows": [
            [("Revenue components per day", 8), ("Payment mix (trips)", 4)],
            [
                ("Average speed by hour (mph)", 4),
                ("Fare per minute by hour", 4),
                ("Card tip % by borough", 4),
            ],
        ],
    },
}
ROW_HEIGHT = {"big_number_total": 25, "table": 60, "deck_polygon": 90, "deck_arc": 110}
DEFAULT_HEIGHT = 50


def row_charts(row):
    """(name, width, height or None) for each chart of a layout row."""
    return [(item[0], item[1], item[2] if len(item) > 2 else None) for item in row]


class Superset:
    """Minimal REST client: JWT login + CSRF token on a cookie session."""

    def __init__(self, base_url, username, password):
        self.base = base_url.rstrip("/")
        self.s = requests.Session()
        # Superset rate-limits the API (50 requests/s): wait and retry instead of failing
        # halfway through. Only 429 is retried, so a real error still surfaces at once
        retry = Retry(
            total=8,
            status_forcelist=[429],
            allowed_methods=None,
            backoff_factor=0.5,
            raise_on_status=False,
        )
        self.s.mount("http://", HTTPAdapter(max_retries=retry))
        self.s.mount("https://", HTTPAdapter(max_retries=retry))
        r = self.s.post(
            f"{self.base}/api/v1/security/login",
            json={"username": username, "password": password, "provider": "db", "refresh": True},
        )
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        csrf = self.s.get(f"{self.base}/api/v1/security/csrf_token/").json()["result"]
        self.s.headers.update({"X-CSRFToken": csrf, "Referer": self.base})

    def _check(self, r):
        if not r.ok:
            raise RuntimeError(f"{r.request.method} {r.url} -> {r.status_code}: {r.text[:500]}")
        return r.json()

    def list(self, resource):
        items, page = [], 0
        while True:
            q = f"(page:{page},page_size:100)"
            data = self._check(self.s.get(f"{self.base}/api/v1/{resource}/", params={"q": q}))
            items += data["result"]
            if len(items) >= data["count"] or not data["result"]:
                return items
            page += 1

    def get(self, resource, obj_id):
        return self._check(self.s.get(f"{self.base}/api/v1/{resource}/{obj_id}"))["result"]

    def create(self, resource, payload):
        return self._check(self.s.post(f"{self.base}/api/v1/{resource}/", json=payload))["id"]

    def update(self, resource, obj_id, payload):
        self._check(self.s.put(f"{self.base}/api/v1/{resource}/{obj_id}", json=payload))
        return obj_id

    def refresh_dataset(self, obj_id):
        self._check(self.s.put(f"{self.base}/api/v1/dataset/{obj_id}/refresh"))

    def upsert(self, resource, existing_id, payload):
        if existing_id is None:
            return self.create(resource, payload), "created"
        return self.update(resource, existing_id, payload), "updated"


def ensure_database(api):
    existing = {d["database_name"]: d["id"] for d in api.list("database")}
    payload = {
        "database_name": DATABASE_NAME,
        "sqlalchemy_uri": SQLALCHEMY_URI,
        "expose_in_sqllab": True,
        "allow_ctas": False,
        "allow_cvas": False,
        "allow_dml": False,
    }
    db_id, action = api.upsert("database", existing.get(DATABASE_NAME), payload)
    print(f"database {DATABASE_NAME!r}: {action} (id={db_id})")
    return db_id


def ensure_datasets(api, db_id):
    existing = {
        (d["schema"], d["table_name"]): d["id"]
        for d in api.list("dataset")
        if (d.get("database") or {}).get("id") == db_id
    }
    ids = {}
    for key, spec in DATASETS.items():
        schema = spec.get("schema", SCHEMA)
        ds_id = existing.get((schema, spec["table"]))
        sql = spec.get("sql", "").strip() or None
        if ds_id is None:
            payload = {"database": db_id, "schema": schema, "table_name": spec["table"]}
            if sql:
                payload["sql"] = sql
            ds_id = api.create("dataset", payload)
        if sql:
            # Virtual dataset: keep its SQL in sync, then re-read the column list
            api.update("dataset", ds_id, {"sql": sql})
            api.refresh_dataset(ds_id)
        current = api.get("dataset", ds_id)
        # Keep ids of existing metrics so updates edit them instead of duplicating
        metric_ids = {m["metric_name"]: m["id"] for m in current["metrics"]}
        metrics = [
            {
                "id": metric_ids[m["metric_name"]],
                "metric_name": m["metric_name"],
                "expression": m["expression"],
            }
            for m in current["metrics"]
            if m["metric_name"] not in spec["metrics"]
        ]
        for name, (expression, fmt, label) in spec["metrics"].items():
            metric = {
                "metric_name": name,
                "expression": expression,
                "d3format": fmt,
                "verbose_name": label,
            }
            if name in metric_ids:
                metric["id"] = metric_ids[name]
            metrics.append(metric)
        columns = {c["column_name"] for c in current["columns"]}
        payload = {"metrics": metrics}
        time_column = spec.get("time_column", "trip_date")
        if time_column in columns:
            payload["main_dttm_col"] = time_column
        api.update("dataset", ds_id, payload)
        ids[key] = ds_id
        print(f"dataset {schema}.{spec['table']}: ok (id={ds_id}, {len(spec['metrics'])} metrics)")
    return ids


def ensure_charts(api, dataset_ids):
    existing = {c["slice_name"]: c["id"] for c in api.list("chart")}
    ids = {}
    for name, (ds_key, (viz_type, params)) in CHARTS.items():
        ds_id = dataset_ids[ds_key]
        full_params = {**NO_FILTER, **params, "viz_type": viz_type, "datasource": f"{ds_id}__table"}
        payload = {
            "slice_name": name,
            "viz_type": viz_type,
            "datasource_id": ds_id,
            "datasource_type": "table",
            "params": json.dumps(full_params),
        }
        chart_id, action = api.upsert("chart", existing.get(name), payload)
        ids[name] = chart_id
        print(f"chart {name!r}: {action} (id={chart_id})")
    return ids


def build_layout(title, rows, chart_ids, note=NOTE):
    """Superset v2 dashboard layout: ROOT > GRID > ROW > CHART/MARKDOWN."""
    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
    }

    def add_row(index, children):
        row_id = f"ROW-{index}"
        layout["GRID_ID"]["children"].append(row_id)
        layout[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [c["id"] for c in children],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for child in children:
            child["parents"] = ["ROOT_ID", "GRID_ID", row_id]
            layout[child["id"]] = child

    add_row(
        0,
        [
            {
                "type": "MARKDOWN",
                "id": "MARKDOWN-note",
                "children": [],
                "meta": {"code": note, "width": 12, "height": 8},
            }
        ],
    )
    for i, row in enumerate(rows, start=1):
        if isinstance(row, str):
            header_id = f"HEADER-{i}"
            layout["GRID_ID"]["children"].append(header_id)
            layout[header_id] = {
                "type": "HEADER",
                "id": header_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {
                    "text": row,
                    "headerSize": "MEDIUM_HEADER",
                    "background": "BACKGROUND_TRANSPARENT",
                },
            }
            continue
        children = []
        for name, width, height in row_charts(row):
            viz_type = CHARTS[name][1][0]
            children.append(
                {
                    "type": "CHART",
                    "id": f"CHART-{chart_ids[name]}",
                    "children": [],
                    "meta": {
                        "chartId": chart_ids[name],
                        "sliceName": name,
                        "width": width,
                        "height": height or ROW_HEIGHT.get(viz_type, DEFAULT_HEIGHT),
                    },
                }
            )
        add_row(i, children)
    return layout


def ensure_dashboards(api, chart_ids):
    existing = {d["slug"]: d["id"] for d in api.list("dashboard") if d.get("slug")}
    for slug, spec in DASHBOARDS.items():
        layout = build_layout(spec["title"], spec["rows"], chart_ids, spec.get("note", NOTE))
        payload = {
            "dashboard_title": spec["title"],
            "slug": slug,
            "published": True,
            "position_json": json.dumps(layout),
            "json_metadata": json.dumps(
                {
                    "color_scheme": "supersetColors",
                    "cross_filters_enabled": True,
                    "label_colors": spec.get("label_colors", {}),
                    # What Superset 5 actually paints from; the browser only rebuilds it
                    # from label_colors when an editor opens the dashboard
                    "map_label_colors": spec.get("label_colors", {}),
                }
            ),
        }
        dash_id, action = api.upsert("dashboard", existing.get(slug), payload)
        # Charts must be linked to the dashboard explicitly (position alone is not enough)
        wanted = {
            chart_ids[name]
            for row in spec["rows"]
            if not isinstance(row, str)
            for name, _, _ in row_charts(row)
        }
        for chart_id in wanted:
            api.update("chart", chart_id, {"dashboards": [dash_id]})
        # A chart dropped from the spec stays linked and Superset shows it below the
        # layout: unlink it (the chart itself is kept)
        linked = api._check(api.s.get(f"{api.base}/api/v1/dashboard/{dash_id}/charts"))
        for chart in linked["result"]:
            if chart["id"] not in wanted:
                api.update("chart", chart["id"], {"dashboards": []})
                print(f"  unlinked chart {chart['slice_name']!r} from {slug}")
        url = f"{BASE_URL}/superset/dashboard/{slug}/"
        print(f"dashboard {spec['title']!r}: {action} (id={dash_id}) -> {url}")


def main():
    user = os.environ.get("SUPERSET_ADMIN_USER")
    password = os.environ.get("SUPERSET_ADMIN_PASSWORD")
    if not user or not password:
        sys.exit("SUPERSET_ADMIN_USER / SUPERSET_ADMIN_PASSWORD must be set")
    api = Superset(BASE_URL, user, password)
    db_id = ensure_database(api)
    dataset_ids = ensure_datasets(api, db_id)
    chart_ids = ensure_charts(api, dataset_ids)
    ensure_dashboards(api, chart_ids)


if __name__ == "__main__":
    main()
