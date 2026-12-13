"""Observability as code (Phase 5a): the provisioning files parse, and every alert watches a real metric.

Unit tests read the files only. The e2e tests ask the live Prometheus and Grafana (`make observe-up`)
whether every metric an alert or a dashboard panel queries is actually scraped, so a renamed
metric can't leave an alert silently evaluating "no data" forever.
"""

from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path

import httpx
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
OBSERVE = ROOT / "observe"
PROMETHEUS_YML = OBSERVE / "prometheus" / "prometheus.yml"
PROVISIONING = OBSERVE / "grafana" / "provisioning"
ALERT_RULES = PROVISIONING / "alerting" / "cdc-rules.yaml"
DASHBOARDS = OBSERVE / "grafana" / "dashboards"
EXPORTER_QUERIES = OBSERVE / "postgres-exporter" / "queries.yaml"
JMX_RULES = ROOT / "cdc" / "connect" / "metrics.yaml"
RUNBOOK = ROOT / "docs" / "runbook.md"

PROMETHEUS_URL = os.environ.get(
    "PROMETHEUS_URL", f"http://localhost:{os.environ.get('PROMETHEUS_PORT', '9090')}"
)
GRAFANA_URL = os.environ.get(
    "GRAFANA_URL", f"http://localhost:{os.environ.get('GRAFANA_PORT', '3000')}"
)

# The alerts the Phase 5a plan asks for; renaming one should be a deliberate change here too.
EXPECTED_ALERTS = {
    "cdc-retained-wal-high",
    "cdc-slot-inactive",
    "cdc-connector-not-running",
    "cdc-capture-lag-high",
    "cdc-heartbeat-stale",
    "kafka-consumer-lag-growing",
}

# PromQL words that look like metric names but are not: aggregations, keywords, functions.
_PROMQL_WORDS = """
    sum min max avg count stddev stdvar topk bottomk quantile count_values group
    by without on ignoring group_left group_right and or unless bool offset
    rate irate increase delta idelta deriv absent absent_over_time vector scalar time
    max_over_time min_over_time avg_over_time sum_over_time last_over_time
    label_replace label_join clamp_min clamp_max abs round histogram_quantile
    changes resets predict_linear timestamp sort sort_desc
"""
PROMQL_WORDS = set(_PROMQL_WORDS.split())


def metric_names(expr: str) -> set[str]:
    """Metric names referenced by a PromQL expression (good enough for this repo's queries)."""
    s = re.sub(r'"(?:[^"\\]|\\.)*"', '""', expr)  # string literals (label values, regexes)
    s = re.sub(r"\{[^}]*\}", "", s)  # label matchers
    s = re.sub(r"\[[^\]]*\]", "", s)  # range and subquery windows
    s = re.sub(r"\b(?:by|without|on|ignoring|group_left|group_right)\s*\([^)]*\)", "", s)
    s = re.sub(r"\$__\w+", "", s)  # Grafana macros ($__rate_interval)
    names = set(re.findall(r"[A-Za-z_:][A-Za-z0-9_:]*", s))
    return {n for n in names if n not in PROMQL_WORDS and not re.fullmatch(r"\d+[smhdwy]?", n)}


def load_rules() -> list[dict]:
    doc = yaml.safe_load(ALERT_RULES.read_text())
    return [r for g in doc["groups"] for r in g["rules"]]


def rule_exprs(rule: dict) -> list[str]:
    return [d["model"]["expr"] for d in rule["data"] if d["datasourceUid"] != "__expr__"]


def dashboard_exprs() -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for path in DASHBOARDS.glob("*.json"):
        dash = json.loads(path.read_text())
        exprs = []
        stack = list(dash["panels"])
        while stack:
            panel = stack.pop()
            stack.extend(panel.get("panels", []))  # panels inside collapsed rows
            exprs += [t["expr"] for t in panel.get("targets", []) if t.get("expr")]
        out[path.name] = exprs
    return out


def github_anchor(heading: str) -> str:
    """The anchor GitHub generates for a Markdown heading."""
    a = heading.strip().lower()
    a = re.sub(r"[^\w\- ]", "", a)
    return a.replace(" ", "-")


def runbook_anchors() -> set[str]:
    return {
        github_anchor(m.group(1))
        for m in re.finditer(r"^#{1,6}\s+(.+)$", RUNBOOK.read_text(), re.M)
    }


# ---------------------------------------------------------------------------------- unit


def test_prometheus_config_scrapes_every_layer():
    cfg = yaml.safe_load(PROMETHEUS_YML.read_text())
    jobs = {j["job_name"]: j for j in cfg["scrape_configs"]}
    assert {"postgres", "kafka-connect", "redpanda", "prometheus"} <= set(jobs)
    assert jobs["redpanda"]["metrics_path"] == "/public_metrics"
    for job in jobs.values():
        assert job["static_configs"][0]["targets"], job["job_name"]


def test_grafana_provisioning_files_parse():
    for path in PROVISIONING.rglob("*.yaml"):
        doc = yaml.safe_load(path.read_text())
        assert doc["apiVersion"] == 1, path
    (ds,) = yaml.safe_load((PROVISIONING / "datasources" / "prometheus.yaml").read_text())[
        "datasources"
    ]
    assert ds["uid"] == "prometheus"
    assert ds["url"] == "http://prometheus:9090"


def test_dashboards_are_valid_and_use_the_provisioned_datasource():
    dashboards = list(DASHBOARDS.glob("*.json"))
    assert dashboards
    for path in dashboards:
        dash = json.loads(path.read_text())
        assert dash["uid"], path
        ids = []
        stack = list(dash["panels"])
        while stack:
            panel = stack.pop()
            stack.extend(panel.get("panels", []))
            ids.append(panel["id"])
            for target in panel.get("targets", []):
                assert target["datasource"]["uid"] == "prometheus", (path.name, panel["title"])
        assert len(ids) == len(set(ids)), f"duplicate panel ids in {path.name}"


def test_alert_rules_are_complete_and_link_to_the_runbook():
    rules = load_rules()
    assert {r["uid"] for r in rules} == EXPECTED_ALERTS
    anchors = runbook_anchors()
    for rule in rules:
        assert rule["condition"] in {d["refId"] for d in rule["data"]}, rule["uid"]
        assert {d["datasourceUid"] for d in rule["data"]} <= {"prometheus", "__expr__"}
        assert rule["labels"]["severity"] in {"page", "ticket"}, rule["uid"]
        assert rule["annotations"]["summary"] and rule["annotations"]["description"]
        url = rule["annotations"]["runbook_url"]
        assert url.split("#")[0].endswith("docs/runbook.md"), url
        assert url.split("#")[1] in anchors, f"{rule['uid']}: no runbook heading for {url}"


def test_alerts_only_use_metrics_our_exporters_define():
    """Offline cross-check: each alert metric comes from a config in this repo (or Redpanda)."""
    custom = {
        f"{prefix}_{name}"
        for prefix, q in yaml.safe_load(EXPORTER_QUERIES.read_text()).items()
        for col in q["metrics"]
        for name, spec in col.items()
        if spec["usage"] != "LABEL"
    }
    jmx_names = [r["name"] for r in yaml.safe_load(JMX_RULES.read_text())["rules"]]
    jmx_exact = {n for n in jmx_names if "$" not in n}
    jmx_prefixes = tuple(n.split("$")[0] for n in jmx_names if "$" in n)

    for rule in load_rules():
        for expr in rule_exprs(rule):
            for name in metric_names(expr):
                assert (
                    name in custom
                    or name in jmx_exact
                    or name.startswith(jmx_prefixes)
                    or name.startswith("redpanda_")
                ), f"{rule['uid']}: {name} is not produced by any exporter config"


def test_metric_name_extraction():
    expr = (
        "(sum by (redpanda_group) (redpanda_kafka_consumer_group_lag_sum) > 100)\n"
        "and (delta(sum by (redpanda_group) (redpanda_kafka_consumer_group_lag_sum)[10m:1m]) > 0)"
    )
    assert metric_names(expr) == {"redpanda_kafka_consumer_group_lag_sum"}
    assert metric_names(
        'sum(rate(redpanda_kafka_records_produced_total{redpanda_topic=~"cdc\\\\..*"}[$__rate_interval]))'
    ) == {"redpanda_kafka_records_produced_total"}
    assert metric_names('absent(up{job="x"}) or vector(0)') == {"up"}
    assert github_anchor("Alert: CDC retained WAL high") == "alert-cdc-retained-wal-high"


# ---------------------------------------------------------------------------------- e2e


@pytest.fixture(scope="module")
def prometheus() -> httpx.Client:
    client = httpx.Client(base_url=PROMETHEUS_URL, timeout=5)
    try:
        client.get("/-/ready").raise_for_status()
    except httpx.HTTPError:
        pytest.fail(f"Prometheus not reachable at {PROMETHEUS_URL}: run `make observe-up` first")
    return client


def scraped(prometheus: httpx.Client, name: str) -> bool:
    r = prometheus.get("/api/v1/series", params={"match[]": name, "start": time.time() - 900})
    r.raise_for_status()
    return bool(r.json()["data"])


def not_scraped(prometheus: httpx.Client, wanted: set[tuple[str, str]], wait_s: float = 90):
    """The (owner, metric) pairs Prometheus has no series for, after waiting up to `wait_s`.

    Right after `make observe-up` some metrics need a scrape or two (consumer-group lag is
    computed every 15 s once enabled), so a fresh stack gets a short grace period.
    """
    deadline = time.monotonic() + wait_s
    missing = {(owner, name) for owner, name in wanted if not scraped(prometheus, name)}
    while missing and time.monotonic() < deadline:
        time.sleep(5)
        missing = {(owner, name) for owner, name in missing if not scraped(prometheus, name)}
    return missing


@pytest.mark.e2e
def test_every_scrape_target_is_up(prometheus):
    targets = prometheus.get("/api/v1/targets").json()["data"]["activeTargets"]
    health = {t["labels"]["job"]: t["health"] for t in targets}
    assert health == {
        "postgres": "up",
        "kafka-connect": "up",
        "redpanda": "up",
        "prometheus": "up",
    }, health


@pytest.mark.e2e
def test_every_alert_metric_is_scraped(prometheus):
    wanted = {
        (rule["uid"], name)
        for rule in load_rules()
        for expr in rule_exprs(rule)
        for name in metric_names(expr)
    }
    missing = not_scraped(prometheus, wanted)
    assert not missing, f"alerts query metrics Prometheus does not have: {sorted(missing)}"


@pytest.mark.e2e
def test_every_dashboard_metric_is_scraped(prometheus):
    wanted = {
        (dash, name)
        for dash, exprs in dashboard_exprs().items()
        for expr in exprs
        for name in metric_names(expr)
    }
    missing = not_scraped(prometheus, wanted)
    assert not missing, (
        f"dashboard panels query metrics Prometheus does not have: {sorted(missing)}"
    )


@pytest.mark.e2e
def test_grafana_loaded_every_alert_rule_and_they_evaluate():
    try:
        r = httpx.get(f"{GRAFANA_URL}/api/prometheus/grafana/api/v1/rules", timeout=5)
        r.raise_for_status()
    except httpx.HTTPError:
        pytest.fail(f"Grafana not reachable at {GRAFANA_URL}: run `make observe-up` first")
    rules = [rule for g in r.json()["data"]["groups"] for rule in g["rules"]]
    titles = {rule["name"] for rule in rules}
    assert titles == {r["title"] for r in load_rules()}
    errors = {
        rule["name"]: rule.get("lastError") for rule in rules if rule.get("health") == "error"
    }
    assert not errors, errors
