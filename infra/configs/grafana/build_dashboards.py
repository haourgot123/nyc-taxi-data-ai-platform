"""Generate the Grafana dashboards (JSON) for the NYC taxi platform.

Dashboards are code: edit this file, then run `make grafana-dashboards` to rewrite
infra/configs/grafana/dashboards/*.json. Grafana reloads them within 30 seconds.

Visual rules:
- One y-axis per chart; series of one chart share a unit.
- Categorical colors come from a fixed, colorblind-validated order (SERIES) and are
  pinned to a series name, so a series keeps its color when others disappear.
- Status colors (GOOD/WARNING/SERIOUS/CRITICAL) are only used for states, always
  together with a text label (value mappings), never for ordinary series.
- Per-container comparisons are meter lists (one bar per row, one color), not
  dozens of colored lines.
- KPI tiles keep a neutral surface; only the value carries the status color.
- Four overview KPIs per row, two charts per row, and a short reading guide.
"""

from __future__ import annotations

import json
from pathlib import Path

OUT_DIR = Path(__file__).parent / "dashboards"
DS = {"type": "prometheus", "uid": "prometheus"}
PROJECT = 'container_label_com_docker_compose_project="nyc-taxi"'

# Categorical slots (dark-mode steps; validated against Grafana's #181b1f surface)
SERIES = ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef"]
# Status palette: reserved for states
GOOD, WARNING, SERIOUS, CRITICAL = "#0aac23", "#fbb315", "#f18a59", "#dc3c3d"
MUTED = "#a6adb8"
# Single hue for meter lists / magnitude
METER = "#338ced"


class Layout:
    """Places panels left to right on Grafana's 24-column grid, wrapping rows."""

    def __init__(self) -> None:
        self.panels: list[dict] = []
        self.x = 0
        self.y = 0
        self.row_h = 0
        self.next_id = 1

    def row(self, title: str) -> None:
        self._newline()
        self._add({"type": "row", "title": title, "collapsed": False, "panels": []}, 24, 1)
        self._newline()

    def add(self, panel: dict, w: int, h: int) -> None:
        if self.x + w > 24:
            self._newline()
        self._add(panel, w, h)

    def _add(self, panel: dict, w: int, h: int) -> None:
        panel["id"] = self.next_id
        panel["gridPos"] = {"x": self.x, "y": self.y, "w": w, "h": h}
        self.next_id += 1
        self.panels.append(panel)
        self.x += w
        self.row_h = max(self.row_h, h)

    def _newline(self) -> None:
        if self.x:
            self.y += self.row_h
        self.x, self.row_h = 0, 0


def _target(expr: str, legend: str = "", ref: str = "A", instant: bool = False, fmt: str = "time_series") -> dict:
    return {
        "datasource": DS,
        "refId": ref,
        "expr": expr,
        "legendFormat": legend,
        "instant": instant,
        "range": not instant,
        "format": fmt,
    }


def _thresholds(steps: list[tuple[float | None, str]]) -> dict:
    return {"mode": "absolute", "steps": [{"value": v, "color": c} for v, c in steps]}


def _value_text(mapping: dict, colors: dict | None = None) -> list[dict]:
    """Value -> text mappings, so a status color always comes with a label."""
    return [
        {
            "type": "value",
            "options": {
                str(k): {"text": text, "index": i, **({"color": colors[k]} if colors and k in colors else {})}
                for i, (k, text) in enumerate(mapping.items())
            },
        }
    ]


def _no_data() -> dict:
    """Missing measurements must not inherit a healthy green threshold."""
    return {"type": "special", "options": {"match": "null", "result": {"text": "No data", "color": MUTED}}}


def guide(title: str, content: str) -> dict:
    """A compact, native Markdown introduction; no custom CSS or plugins."""
    return {
        "type": "text",
        "title": "",
        "transparent": True,
        "options": {"mode": "markdown", "content": f"### {title}\n\n{content}"},
    }


def stat(
    title: str,
    expr: str,
    *,
    unit: str = "short",
    steps: list[tuple[float | None, str]],
    texts: dict | None = None,
    sparkline: bool = False,
    description: str = "",
    decimals: int | None = None,
) -> dict:
    """Quiet KPI tile: a readable current value and an optional trend."""
    defaults: dict = {
        "unit": unit,
        "color": {"mode": "thresholds"},
        "thresholds": _thresholds(steps),
        "noValue": "No data",
        "mappings": [_no_data()],
    }
    if texts:
        defaults["mappings"] += _value_text(texts, colors={-1: MUTED})
    if decimals is not None:
        defaults["decimals"] = decimals
    return {
        "type": "stat",
        "title": title,
        "description": description,
        "datasource": DS,
        "targets": [_target(expr, instant=not sparkline)],
        "fieldConfig": {"defaults": defaults, "overrides": []},
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "colorMode": "value",
            "graphMode": "area" if sparkline else "none",
            "justifyMode": "center",
            "textMode": "value",
            "wideLayout": True,
            "text": {"valueSize": 32},
        },
    }


def timeseries(
    title: str,
    series: list[tuple[str, str, str]],
    *,
    unit: str = "short",
    stack: bool = False,
    description: str = "",
    threshold_line: tuple[float, str] | None = None,
    bars: bool = False,
    legend_values: bool = False,
    max_value: float | None = None,
) -> dict:
    """Time series. `series` = [(expr, legend, color)]; colors are pinned per legend."""
    custom: dict = {
        "drawStyle": "bars" if bars else "line",
        "lineWidth": 2,
        "fillOpacity": 35 if stack else (60 if bars else (10 if len(series) == 1 else 0)),
        "showPoints": "never",
        "spanNulls": False,
        "axisBorderShow": False,
        "axisColorMode": "text",
        "axisSoftMin": 0,
        "stacking": {"mode": "normal" if stack else "none", "group": "A"},
        "thresholdsStyle": {"mode": "dashed" if threshold_line else "off"},
    }
    defaults: dict = {"unit": unit, "custom": custom, "color": {"mode": "fixed", "fixedColor": series[0][2]}}
    if max_value is not None:
        custom["axisSoftMax"] = max_value
    if threshold_line:
        value, color = threshold_line
        # Transparent below the limit; the limit itself is drawn as a status line
        defaults["thresholds"] = _thresholds([(None, "transparent"), (value, color)])
    overrides = [
        {
            "matcher": {"id": "byName", "options": legend},
            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}],
        }
        for _, legend, color in series
    ]
    return {
        "type": "timeseries",
        "title": title,
        "description": description,
        "datasource": DS,
        "targets": [_target(e, legend, chr(ord("A") + i)) for i, (e, legend, _) in enumerate(series)],
        "fieldConfig": {"defaults": defaults, "overrides": overrides},
        "options": {
            # Keep the latest value visible without requiring a hover.
            "legend": {
                "showLegend": True,
                "displayMode": "table",
                "placement": "bottom",
                "calcs": ["lastNotNull", "mean"] if legend_values else ["lastNotNull"],
            },
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
    }


def meter_list(
    title: str,
    expr: str,
    legend: str,
    *,
    unit: str = "short",
    max_value: float | None = None,
    steps: list[tuple[float | None, str]] | None = None,
    description: str = "",
    no_value: str = "",
    decimals: int | None = None,
) -> dict:
    """Horizontal bar gauge: a name, a bar and a value per row (one hue by default)."""
    defaults: dict = {
        "unit": unit,
        "min": 0,
        "color": {"mode": "thresholds"},
        "thresholds": _thresholds(steps or [(None, METER)]),
        "noValue": "No data",
        "mappings": [_no_data()],
    }
    if max_value is not None:
        defaults["max"] = max_value
    if no_value:
        defaults["noValue"] = no_value
    if decimals is not None:
        defaults["decimals"] = decimals
    return {
        "type": "bargauge",
        "title": title,
        "description": description,
        "datasource": DS,
        "targets": [_target(expr, legend, instant=True)],
        "fieldConfig": {"defaults": defaults, "overrides": []},
        "options": {
            "orientation": "horizontal",
            "displayMode": "basic",
            "valueMode": "text",
            "showUnfilled": True,
            "namePlacement": "left",
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "minVizHeight": 16,
            "maxVizHeight": 26,
            "text": {"titleSize": 14, "valueSize": 14},
        },
    }


def alerts_table() -> dict:
    """Firing Prometheus alerts (also sent to Slack through Alertmanager)."""
    return {
        "type": "table",
        "title": "Firing alerts",
        "description": "Prometheus alert rules currently firing (infra/configs/prometheus/rules).",
        "datasource": DS,
        "targets": [_target('ALERTS{alertstate="firing"}', instant=True, fmt="table")],
        "fieldConfig": {
            "defaults": {"noValue": "No firing alerts", "custom": {"align": "left"}},
            "overrides": [
                {
                    "matcher": {"id": "byName", "options": "Severity"},
                    "properties": [
                        {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                        {
                            "id": "mappings",
                            "value": [
                                {
                                    "type": "value",
                                    "options": {
                                        "critical": {"text": "critical", "color": CRITICAL, "index": 0},
                                        "warning": {"text": "warning", "color": WARNING, "index": 1},
                                    },
                                }
                            ],
                        },
                    ],
                }
            ],
        },
        "transformations": [
            {
                "id": "organize",
                "options": {
                    "excludeByName": {"Time": True, "Value": True, "__name__": True, "alertstate": True},
                    "indexByName": {"alertname": 0, "severity": 1},
                    "renameByName": {
                        "alertname": "Alert",
                        "severity": "Severity",
                        "job": "Service",
                        "instance": "Instance",
                        "connector": "Connector",
                        "name": "Container",
                    },
                },
            }
        ],
        "options": {"showHeader": True, "cellHeight": "md", "sortBy": [{"displayName": "Severity", "desc": False}]},
    }


def dashboard(uid: str, title: str, description: str, layout: Layout) -> dict:
    return {
        "uid": uid,
        "title": title,
        "description": description,
        "tags": ["nyc-taxi"],
        "timezone": "browser",
        "refresh": "30s",
        "time": {"from": "now-1h", "to": "now"},
        "timepicker": {"refresh_intervals": ["15s", "30s", "1m", "5m"]},
        "schemaVersion": 41,
        "editable": False,
        "graphTooltip": 1,  # shared crosshair across panels
        "links": [
            {
                "type": "link",
                "title": label,
                "url": f"/d/{target}",
                "icon": "dashboard",
                "keepTime": True,
                "includeVars": False,
                "targetBlank": False,
            }
            for target, label in [("nyc-taxi-overview", "Pipeline overview"), ("nyc-taxi-infra", "Infrastructure")]
            if target != uid
        ],
        "panels": layout.panels,
    }


# ---------------------------------------------------------------------------
# Platform overview: is data flowing end to end, and is anything broken?
# ---------------------------------------------------------------------------
def platform_overview() -> dict:
    lay = Layout()
    lay.add(
        guide(
            "NYC Taxi · Pipeline health",
            "Postgres → Debezium → Kafka → Iceberg Bronze → Silver / Gold\n\n"
            "**Read first:** health → freshness → throughput. "
            "Bronze commits every **5 min**; Silver / Gold refresh every **30 min**.",
        ),
        24,
        4,
    )
    lay.row("01 · Service health")
    lay.add(
        stat(
            "Active alerts",
            'count(ALERTS{alertstate="firing"}) or vector(0)',
            steps=[(None, GOOD), (1, CRITICAL)],
            texts={0: "All clear"},
            description="Alert rules currently firing; details in the table at the bottom.",
        ),
        6,
        4,
    )
    lay.add(
        stat(
            "Targets down",
            "count(up == 0) or vector(0)",
            steps=[(None, GOOD), (1, CRITICAL)],
            texts={0: "All up"},
            description="Components Prometheus cannot scrape.",
        ),
        6,
        4,
    )
    lay.add(
        stat(
            "Connector tasks",
            'sum(kafka_connect_connector_tasks{state="running"}) or vector(0)',
            steps=[(None, CRITICAL), (2, GOOD)],
            texts={0: "0 / 2 running", 1: "1 / 2 running", 2: "2 / 2 running"},
            description="Expected 2: the Debezium source and the Iceberg sink.",
        ),
        6,
        4,
    )
    lay.add(
        stat(
            "Source connection",
            'max(debezium_postgres_connected{context="streaming"}) or vector(0)',
            steps=[(None, CRITICAL), (1, GOOD)],
            texts={0: "Disconnected", 1: "Connected"},
            description="Debezium streaming connection to the source database.",
        ),
        6,
        4,
    )
    lay.row("02 · Freshness & delivery")
    lay.add(
        stat(
            "CDC delay",
            'max(debezium_postgres_millisecondsbehindsource{context="streaming"})',
            unit="ms",
            steps=[(None, GOOD), (60000, WARNING), (300000, CRITICAL)],
            texts={-1: "Not available"},
            description="Debezium delay. Warning at 1 min; critical at 5 min. A reported -1 means delay is unavailable.",
        ),
        6,
        4,
    )
    lay.add(
        stat(
            "Sink backlog",
            'sum(kminion_kafka_consumer_group_topic_lag{group_id="connect-iceberg-sink-bronze"})',
            steps=[(None, GOOD), (50000, WARNING), (200000, CRITICAL)],
            sparkline=True,
            description=(
                "CDC events in Kafka not committed to Iceberg yet. The sink commits every "
                "5 minutes, so a sawtooth up to ~25k is normal."
            ),
        ),
        6,
        4,
    )
    lay.add(
        stat(
            "Retained WAL",
            'max(pg_replication_slots_pg_wal_lsn_diff{slot_name="debezium_cdc"})',
            unit="bytes",
            steps=[(None, GOOD), (1024**3, WARNING), (2 * 1024**3, CRITICAL)],
            sparkline=True,
            description="WAL Postgres keeps until Debezium confirms it; the slot is dropped at 8GB.",
        ),
        6,
        4,
    )
    lay.add(
        stat(
            "Successful runs · 2h",
            # increase() misses a counter's first value, so series that appeared within
            # the window are added in full
            '(sum(increase(airflow_dagrun_duration_seconds_count{dag_id="lakehouse_refresh", state="success"}[2h])) or vector(0))'
            ' + (sum(airflow_dagrun_duration_seconds_count{dag_id="lakehouse_refresh", state="success"}'
            ' unless airflow_dagrun_duration_seconds_count{dag_id="lakehouse_refresh", state="success"} offset 2h) or vector(0))',
            steps=[(None, CRITICAL), (1, WARNING), (3, GOOD)],
            decimals=0,
            description="Successful lakehouse_refresh runs in the last 2 hours (scheduled every 30 min, so ~4).",
        ),
        6,
        4,
    )

    lay.row("03 · Streaming throughput")
    lay.add(
        timeseries(
            "Event throughput · rows/s",
            [
                (
                    'sum(rate(kafka_connect_source_record_write_total{connector="debezium-postgres-cdc"}[5m]))',
                    "Debezium → Kafka",
                    SERIES[0],
                ),
                (
                    'sum(rate(kafka_server_brokertopicmetrics_messagesinpersec_total{topic="cdc.public.trips"}[5m]))',
                    "Kafka · trips",
                    SERIES[1],
                ),
                (
                    'sum(rate(kafka_connect_sink_record_read_total{connector="iceberg-sink-bronze"}[5m]))',
                    "Kafka → Iceberg sink",
                    SERIES[2],
                ),
            ],
            unit="suffix: rows/s",
            legend_values=True,
            description="All three lines should overlap (the legend shows each value): a gap means a stage is falling behind.",
        ),
        12,
        8,
    )
    lay.add(
        timeseries(
            "Bronze backlog · events",
            [
                (
                    'sum(kminion_kafka_consumer_group_topic_lag{group_id="connect-iceberg-sink-bronze"})',
                    "Sink lag",
                    SERIES[0],
                )
            ],
            description="Drops to ~0 at every Iceberg commit (5 min). A line that keeps rising means commits stopped.",
            threshold_line=(200000, CRITICAL),
        ),
        12,
        8,
    )
    lay.row("04 · Replication pressure")
    lay.add(
        timeseries(
            "Source delay",
            [('max(debezium_postgres_millisecondsbehindsource{context="streaming"} >= 0)', "Delay", SERIES[0])],
            unit="ms",
            threshold_line=(300000, CRITICAL),
            description="Debezium behind Postgres; dashed line at 5 min. Unavailable (-1) measurements are omitted.",
        ),
        12,
        7,
    )
    lay.add(
        timeseries(
            "WAL retained by the replication slot",
            [('max(pg_replication_slots_pg_wal_lsn_diff{slot_name="debezium_cdc"})', "WAL retained", SERIES[0])],
            unit="bytes",
            threshold_line=(2 * 1024**3, CRITICAL),
            description="Alert threshold at 2GB; Postgres drops the slot at 8GB (max_slot_wal_keep_size).",
        ),
        12,
        7,
    )

    lay.row("05 · Lakehouse & orchestration")
    task_results = meter_list(
        "Airflow task results (24h)",
        # Airflow 3 emits success / failure counters without task labels
        'label_replace(sum(increase(airflow_ti_successes_total[24h])), "state", "success", "", "")'
        ' or label_replace(sum(increase(airflow_ti_failures_total[24h])), "state", "failed", "", "")',
        "{{state}}",
        decimals=0,
        no_value="No finished tasks yet",
        description="Finished task instances by final state.",
    )
    # States carry status colors (with their names as labels)
    task_results["fieldConfig"]["overrides"] = [
        {
            "matcher": {"id": "byName", "options": state},
            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}],
        }
        for state, color in [("success", GOOD), ("failed", CRITICAL)]
    ]
    lay.add(task_results, 12, 8)
    lay.add(
        timeseries(
            "Lakehouse refresh · duration",
            [
                (
                    'sum(rate(airflow_dagrun_duration_seconds_sum{dag_id="lakehouse_refresh", state="success"}[1h]))'
                    ' / sum(rate(airflow_dagrun_duration_seconds_count{dag_id="lakehouse_refresh", state="success"}[1h]))',
                    "Average run (1h window)",
                    SERIES[0],
                )
            ],
            unit="s",
            description="Bronze → Silver → Gold + quality checks, successful runs only.",
        ),
        12,
        8,
    )
    lay.add(
        timeseries(
            "Lakekeeper requests by status",
            [
                (
                    'sum(rate(axum_http_requests_total{job="lakekeeper", status=~"2.."}[5m])) or vector(0)',
                    "2xx · success",
                    GOOD,
                ),
                (
                    'sum(rate(axum_http_requests_total{job="lakekeeper", status=~"4.."}[5m]))',
                    "4xx · client errors",
                    WARNING,
                ),
                (
                    'sum(rate(axum_http_requests_total{job="lakekeeper", status=~"5.."}[5m]))',
                    "5xx · server errors",
                    CRITICAL,
                ),
            ],
            unit="reqps",
            description="Catalog API calls from the sink, Spark and Trino. 4xx includes normal 'table not found' checks.",
        ),
        12,
        8,
    )
    lay.add(
        timeseries(
            "Trino queries",
            [
                ("max(trino_execution_name_QueryManager_RunningQueries)", "Running", SERIES[0]),
                ("max(trino_execution_name_QueryManager_QueuedQueries)", "Queued", SERIES[1]),
            ],
            description="Queries from Superset dashboards and Airflow quality checks.",
        ),
        12,
        8,
    )

    lay.row("06 · Alerts & scrape availability")
    targets = meter_list(
        "Metrics targets · current state",
        'sort(label_replace(min by (job, instance) (up), "target", "$1", "instance", "([^:]+):.*"))',
        "{{target}}",
        max_value=1,
        steps=[(None, CRITICAL), (1, GOOD)],
        description="Prometheus scrape availability only. UP means metrics are reachable; check the pipeline KPIs for application health.",
    )
    targets["fieldConfig"]["defaults"]["mappings"] += _value_text({0: "DOWN", 1: "UP"})
    lay.add(targets, 12, 10)
    lay.add(alerts_table(), 12, 10)
    return dashboard(
        "nyc-taxi-overview",
        "Platform overview",
        "End-to-end health of the CDC → lakehouse pipeline.",
        lay,
    )


# ---------------------------------------------------------------------------
# Infrastructure: containers, JVMs, Kafka storage and the Docker host
# ---------------------------------------------------------------------------
COMPONENTS = [
    ("Kafka & CDC", "broker|schema-registry|debezium|iceberg-sink|kafka-ui|kminion"),
    ("Lakehouse", "lakekeeper|lakekeeper-db|trino"),
    ("Orchestration", "airflow-.*"),
    ("BI", "superset|superset-db"),
    ("Source", "postgresql|simulator"),
    ("Monitoring", "prometheus|grafana|cadvisor|node-exporter|postgres-exporter|statsd-exporter"),
]


def infrastructure() -> dict:
    lay = Layout()
    lay.add(
        guide(
            "NYC Taxi · Infrastructure",
            "Docker host / containers / JVMs / Kafka\n\n"
            "**Read first:** host capacity → container health → resource usage. "
            "CPU is measured in **cores**; memory is the container **working set**.",
        ),
        24,
        4,
    )
    lay.row("01 · Host capacity")
    lay.add(
        stat(
            "Docker disk free",
            'min(node_filesystem_avail_bytes{mountpoint="/var/lib/docker"} / node_filesystem_size_bytes{mountpoint="/var/lib/docker"})',
            unit="percentunit",
            steps=[(None, CRITICAL), (0.15, WARNING), (0.3, GOOD)],
            description="Free space on the Docker VM disk (images, volumes, Kafka data).",
        ),
        8,
        4,
    )
    lay.add(
        stat(
            "Memory used",
            "max(1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)",
            unit="percentunit",
            steps=[(None, GOOD), (0.8, WARNING), (0.9, CRITICAL)],
            sparkline=True,
            description="Memory used inside the Docker VM, all containers included.",
        ),
        8,
        4,
    )
    lay.add(
        stat(
            "CPU busy",
            '1 - avg(rate(node_cpu_seconds_total{mode="idle"}[5m]))',
            unit="percentunit",
            steps=[(None, GOOD), (0.8, WARNING), (0.95, CRITICAL)],
            sparkline=True,
            description="Docker host CPU usage, averaged across cores over 5 min.",
        ),
        8,
        4,
    )

    lay.row("02 · Container health")
    lay.add(
        stat(
            "Platform containers",
            f"count(container_last_seen{{{PROJECT}}})",
            steps=[(None, METER)],
            description="Running containers of the nyc-taxi compose project.",
        ),
        8,
        4,
    )
    lay.add(
        stat(
            "OOM kills (24h)",
            f"sum(increase(container_oom_events_total{{{PROJECT}}}[24h])) or vector(0)",
            steps=[(None, GOOD), (1, CRITICAL)],
            decimals=0,
            texts={0: "None"},
        ),
        8,
        4,
    )
    lay.add(
        stat(
            "Restarts (24h)",
            f"sum(changes(container_start_time_seconds{{{PROJECT}}}[24h])) or vector(0)",
            steps=[(None, GOOD), (1, WARNING), (5, CRITICAL)],
            decimals=0,
            texts={0: "None"},
            description="Container (re)starts, incl. deploys; see the per-container list below.",
        ),
        8,
        4,
    )

    lay.row("03 · Container resource usage")
    lay.add(
        meter_list(
            "Memory by container",
            f"sort_desc(sum by (name) (container_memory_working_set_bytes{{{PROJECT}}}))",
            "{{name}}",
            unit="bytes",
            description="Working set (what the kernel counts against limits).",
        ),
        12,
        15,
    )
    lay.add(
        meter_list(
            "CPU by container",
            f"sort_desc(sum by (name) (rate(container_cpu_usage_seconds_total{{{PROJECT}}}[5m])))",
            "{{name}}",
            unit="suffix: cores",
            decimals=2,
            description="CPU cores in use (5-minute average).",
        ),
        12,
        15,
    )
    groups = [
        (
            f'sum(container_memory_working_set_bytes{{{PROJECT}, name=~"{regex}"}})',
            label,
            SERIES[i],
        )
        for i, (label, regex) in enumerate(COMPONENTS)
    ]
    groups.append(
        (
            'sum(container_memory_working_set_bytes{image=~"nyc-taxi/spark-jobs.*"}) or vector(0)',
            "Spark jobs",
            SERIES[len(COMPONENTS)],
        )
    )
    lay.row("04 · Resource trends")
    lay.add(
        timeseries(
            "Host utilization",
            [
                ('1 - avg(rate(node_cpu_seconds_total{mode="idle"}[5m]))', "CPU busy", SERIES[0]),
                ("max(1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)", "Memory used", SERIES[1]),
            ],
            unit="percentunit",
            max_value=1,
            threshold_line=(0.9, WARNING),
            description="Host CPU and memory on the same 0–100% scale. Dashed guide at 90% utilization.",
        ),
        12,
        9,
    )
    lay.add(
        timeseries(
            "Memory by component",
            groups,
            unit="bytes",
            stack=True,
            description="The top edge is the platform total; Spark jobs appear while Airflow runs them.",
        ),
        12,
        9,
    )

    lay.row("05 · JVM, storage & restarts")
    lay.add(
        meter_list(
            "JVM heap · % of maximum",
            'sort_desc(100 * label_replace(jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"}, "svc", "$1", "instance", "([^:]+):.*"))',
            "{{svc}}",
            unit="percent",
            max_value=100,
            steps=[(None, METER), (80, WARNING), (90, CRITICAL)],
            description="Heap near the -Xmx cap only means more GC work; sustained >90% risks OutOfMemoryError.",
        ),
        8,
        7,
    )
    lay.add(
        meter_list(
            "Kafka topic size on disk",
            "sort_desc(topk(8, sum by (topic) (kafka_log_size_bytes)))",
            "{{topic}}",
            unit="bytes",
            description="Largest topics; retention is 7 days.",
        ),
        8,
        7,
    )
    lay.add(
        meter_list(
            "Restarts per container (24h)",
            f"sort_desc(sum by (name) (changes(container_start_time_seconds{{{PROJECT}}}[24h])) > 0)",
            "{{name}}",
            decimals=0,
            no_value="No restarts",
        ),
        8,
        7,
    )
    lay.row("06 · Kafka & JVM trends")
    lay.add(
        timeseries(
            "Kafka broker traffic",
            [
                ('sum(rate(kafka_server_brokertopicmetrics_bytesinpersec_total{topic="_all"}[5m]))', "Bytes in", SERIES[0]),
                ('sum(rate(kafka_server_brokertopicmetrics_bytesoutpersec_total{topic="_all"}[5m]))', "Bytes out", SERIES[1]),
            ],
            unit="Bps",
            legend_values=True,
            description="Compressed bytes (Avro + zstd) written by producers and read by consumers.",
        ),
        12,
        8,
    )
    lay.add(
        timeseries(
            "JVM heap used",
            [
                ('sum(jvm_memory_used_bytes{area="heap", instance="broker:9404"})', "broker", SERIES[0]),
                ('sum(jvm_memory_used_bytes{area="heap", worker="debezium"})', "debezium", SERIES[1]),
                ('sum(jvm_memory_used_bytes{area="heap", worker="iceberg-sink"})', "iceberg-sink", SERIES[2]),
            ],
            unit="bytes",
            legend_values=True,
            description="The saw-tooth is garbage collection; caps: broker 1GB, debezium 512MB, sink 768MB.",
        ),
        12,
        8,
    )
    return dashboard(
        "nyc-taxi-infra",
        "Infrastructure",
        "Containers, JVM heaps, Kafka storage and the Docker host.",
        lay,
    )


def main() -> None:
    OUT_DIR.mkdir(exist_ok=True)
    for name, board in [("platform-overview", platform_overview()), ("infrastructure", infrastructure())]:
        path = OUT_DIR / f"{name}.json"
        path.write_text(json.dumps(board, indent=2) + "\n")
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
