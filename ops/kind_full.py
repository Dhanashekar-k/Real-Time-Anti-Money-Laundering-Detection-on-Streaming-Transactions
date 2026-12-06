"""What the whole system on kind shows (M14 part 2): one JSON, `results/M14/kind_full.json`.

    python -m ops.kind_full forwards|monitoring|dashboards|panels|drift|memory|show [--window 3h]

Each subcommand reads the running kind cluster and writes ITS section of the JSON (the others are
kept), so the evidence can be collected in the order the rehearsal runs. Nothing is typed in: every
number comes from `kubectl`, the Prometheus and Grafana APIs of the cluster, or the Pods' own
metrics. No AWS call; every cluster call goes through `ops.kind_rehearsal.kubectl`, which refuses a
cluster that is not a single local kind one.

The Prometheus, Grafana, UI, API and Flink UI are reached through `ops.port_forward` (started
separately: `make kind-port-forward`, plus `--only prometheus`); this is also check (b): that the
forwards answer.

    forwards    the four forwards and Prometheus answer (UI, API, Grafana, Flink UI)
    monitoring  (a) the monitoring pods' memory against their requests; (c) the Kafka exporter
                PodMonitor is a Prometheus target and is up
    dashboards  (d) both dashboards are in Grafana (loaded through the sidecar) and their
                datasource answers a query
    panels      every dashboard panel's query run against Prometheus over `--window`: which
                panels have series (one with none shows "No data"; the reason is not guessed)
    drift       (e) the drift monitor reads `tx.features` and `tx.scores` from the start: its
                records_in_total against the topics' totals
    memory      the peak working-set memory of every container over `--window` against its request
                (Prometheus `max_over_time` of cAdvisor's container_memory_working_set_bytes)

Peak is Prometheus's, scraped every 30 s by default: a spike shorter than that can be missed, and
the working set includes the page cache a container has touched. A container with no memory
request counts 0.
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from ops import kind_rehearsal as kr
from ops import port_forward as pf

ROOT = kr.ROOT
OUT = ROOT / "results" / "M14" / "kind_full.json"
PROM = "http://127.0.0.1:19090"
GRAFANA = "http://127.0.0.1:13000"
UI = "http://127.0.0.1:18080"
API = "http://127.0.0.1:18000"
FLINK = "http://127.0.0.1:18081"
DASHBOARD_DIR = kr.ROOT / "infra" / "compose" / "grafana" / "dashboards"
DASHBOARDS = ("pipeline", "drift")  # infra/compose/grafana/dashboards/<name>.json
MIB = 1024 * 1024


class EvidenceError(RuntimeError):
    pass


# --- pure parts (unit-tested) ---------------------------------------------------------------------


def quantity_mi(q: str | None) -> float:
    """A Kubernetes memory quantity in MiB (`384Mi`, `1Gi`, `500M`, `128974848`)."""
    if not q:
        return 0.0
    units = {"Ki": 1 / 1024, "Mi": 1.0, "Gi": 1024.0, "Ti": 1024.0**2,
             "K": 1000 / MIB, "M": 1e6 / MIB, "G": 1e9 / MIB}  # fmt: skip
    for suffix, factor in sorted(units.items(), key=lambda kv: -len(kv[0])):
        if q.endswith(suffix):
            return float(q[: -len(suffix)]) * factor
    return float(q) / MIB


def requests_by_container(pods: Mapping[str, Any]) -> dict[tuple[str, str, str], dict[str, Any]]:
    """(namespace, pod, container) -> memory request and limit in MiB, from `get pods -o json`."""
    out: dict[tuple[str, str, str], dict[str, Any]] = {}
    for pod in pods["items"]:
        meta = pod["metadata"]
        for c in pod["spec"].get("containers", []):
            res = c.get("resources") or {}
            out[(meta["namespace"], meta["name"], c["name"])] = {
                "request_mi": quantity_mi((res.get("requests") or {}).get("memory")),
                "limit_mi": quantity_mi((res.get("limits") or {}).get("memory")) or None,
            }
    return out


def compare_peaks(
    peaks_bytes: Mapping[tuple[str, str, str], float],
    requests: Mapping[tuple[str, str, str], Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """One row per container that has a peak: peak, request, and `over_request`. A container with
    no request is over by definition (it is best effort: the scheduler counted it as 0)."""
    rows = []
    for key, peak in sorted(peaks_bytes.items()):
        req = requests.get(key)
        if req is None:  # a pod that is gone, or a container name Prometheus knows and kubectl not
            continue
        peak_mi = peak / MIB
        rows.append({
            "namespace": key[0], "pod": key[1], "container": key[2],
            "peak_mi": round(peak_mi, 1),
            "request_mi": round(req["request_mi"], 1),
            "limit_mi": None if req["limit_mi"] is None else round(req["limit_mi"], 1),
            "over_request": peak_mi > req["request_mi"],
            "share_of_limit": (
                None if not req["limit_mi"] else round(peak_mi / req["limit_mi"], 3)
            ),
        })  # fmt: skip
    return rows


def pod_sums(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Per pod: the sum of its containers' peaks against the sum of their requests (the scheduler
    counts the sum). The sum of peaks is an upper bound: the peaks need not coincide."""
    pods: dict[tuple[str, str], list[float]] = {}
    for r in rows:
        acc = pods.setdefault((r["namespace"], r["pod"]), [0.0, 0.0])
        acc[0] += r["peak_mi"]
        acc[1] += r["request_mi"]
    return [
        {
            "namespace": ns,
            "pod": pod,
            "sum_of_peaks_mi": round(p, 1),
            "sum_of_requests_mi": round(q, 1),
            "over_request": p > q,
        }  # fmt: skip
        for (ns, pod), (p, q) in sorted(pods.items())
    ]


def release_of(pod: str) -> str:
    """`monitoring-grafana-7d9...-abc12` -> `monitoring-grafana` (what a Deployment is called)."""
    parts = pod.split("-")
    while parts and (len(parts[-1]) in (5, 9, 10) and parts[-1].isalnum()):
        parts.pop()
    return "-".join(parts) or pod


# --- thin IO --------------------------------------------------------------------


def _get(url: str, *, auth: tuple[str, str] | None = None, timeout: float = 10.0) -> Any:
    req = urllib.request.Request(url)
    if auth:
        token = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - loopback only
        body = resp.read().decode()
        return json.loads(body) if "json" in resp.headers.get("Content-Type", "") else body


def prom(query: str) -> list[dict[str, Any]]:
    got = _get(f"{PROM}/api/v1/query?" + urllib.parse.urlencode({"query": query}))
    if got["status"] != "success":
        raise EvidenceError(f"prometheus: {got}")
    return got["data"]["result"]


def _answers(url: str, path: str) -> dict[str, Any]:
    try:
        with urllib.request.urlopen(url + path, timeout=10) as resp:  # noqa: S310
            return {"url": url + path, "status": resp.status, "answers": True}
    except urllib.error.HTTPError as exc:  # a 3xx/4xx page still means the service answers
        return {"url": url + path, "status": exc.code, "answers": exc.code < 500}
    except Exception as exc:  # noqa: BLE001
        return {"url": url + path, "answers": False, "error": f"{type(exc).__name__}: {exc}"[:200]}


def _save(section: str, value: Any) -> None:
    from batch.spark import common

    doc = json.loads(OUT.read_text()) if OUT.is_file() else {}
    doc[section] = value
    doc.update(common.provenance())
    doc["what"] = "the whole system on a local kind cluster (M14 part 2); no AWS call"
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, indent=2, sort_keys=True, default=str) + "\n")


def _pods() -> dict[str, Any]:
    return json.loads(kr._text(kr.kubectl("get", "pods", "-A", "-o", "json",
                                           capture_output=True, text=True)))  # fmt: skip


def grafana_auth() -> tuple[str, str]:
    """admin and the password of the in-cluster Secret (a scratch cluster's; never printed)."""
    out = kr._text(
        kr.kubectl("-n", "monitoring", "get", "secret", "monitoring-grafana",
                   "-o", "jsonpath={.data.admin-password}", capture_output=True, text=True)
    )  # fmt: skip
    return "admin", base64.b64decode(out).decode()


# --- the checks -----------------------------------------------------------------


def check_forwards() -> dict[str, Any]:
    probes = {
        "ui": _answers(UI, "/healthz"), "api": _answers(API, "/healthz"),
        "grafana": _answers(GRAFANA, "/api/health"), "flink": _answers(FLINK, "/overview"),
        "prometheus": _answers(PROM, "/-/ready"),
    }  # fmt: skip
    # the UI page itself, not only the proxy's health answer
    probes["ui_index"] = _answers(UI, "/")
    probes["ui_through_to_api"] = _answers(UI, "/api/healthz")
    probes["all_answer"] = all(p["answers"] for p in probes.values())
    probes["forwards"] = [f.name for f in pf.FORWARDS]
    return probes


def check_monitoring() -> dict[str, Any]:
    requests = requests_by_container(_pods())
    now = {
        (r["metric"].get("namespace"), r["metric"].get("pod"), r["metric"].get("container")): float(
            r["value"][1]
        )
        for r in prom('container_memory_working_set_bytes{namespace="monitoring",container!=""}')
    }  # fmt: skip
    rows = compare_peaks(now, requests)
    targets = _get(f"{PROM}/api/v1/targets?state=active")["data"]["activeTargets"]
    exporter = [
        {
            "pool": t["scrapePool"],
            "health": t["health"],
            "pod": t["labels"].get("pod"),
            "job": t["labels"].get("job"),
            "last_error": t.get("lastError") or None,
        }  # fmt: skip
        for t in targets
        if "kafka" in t["scrapePool"].lower() or "exporter" in (t["labels"].get("pod") or "")
    ]
    lag = prom("kafka_consumergroup_lag")
    return {
        "monitoring_pods_now": rows,
        "monitoring_sum_requests_mi": round(sum(r["request_mi"] for r in rows), 1),
        "monitoring_sum_now_mi": round(sum(r["peak_mi"] for r in rows), 1),
        "kafka_exporter_targets": exporter,
        "kafka_exporter_is_a_target": any(t["health"] == "up" for t in exporter),
        "kafka_consumergroup_lag_series": len(lag),
        "active_targets": len(targets),
        "targets_not_up": [
            {"pool": t["scrapePool"], "error": t.get("lastError")}
            for t in targets
            if t["health"] != "up"
        ],
    }


def check_dashboards() -> dict[str, Any]:
    auth = grafana_auth()
    found = _get(f"{GRAFANA}/api/search?type=dash-db", auth=auth)
    by_title = {d["title"]: d for d in found}
    out: dict[str, Any] = {"dashboards_in_grafana": sorted(by_title), "checked": {}}
    for name in DASHBOARDS:
        src = json.loads((ROOT / "infra/compose/grafana/dashboards" / f"{name}.json").read_text())
        hit = by_title.get(src["title"])
        entry: dict[str, Any] = {"title": src["title"], "loaded": hit is not None}
        if hit:
            dash = _get(f"{GRAFANA}/api/dashboards/uid/{hit['uid']}", auth=auth)["dashboard"]
            entry["panels"] = len(dash.get("panels", []))
            entry["panels_in_source"] = len(src.get("panels", []))
            entry["same_panel_count"] = entry["panels"] == entry["panels_in_source"]
        out["checked"][name] = entry
    health = _get(f"{GRAFANA}/api/datasources/uid/prometheus/health", auth=auth)
    out["datasource_prometheus_health"] = health
    out["datasource_answers_a_query"] = bool(prom("up"))
    out["both_loaded"] = all(e["loaded"] for e in out["checked"].values())
    return out


def check_drift() -> dict[str, Any]:
    from services.common import settings  # noqa: F401 - the same names the monitor uses

    in_total = {
        r["metric"].get("topic"): float(r["value"][1])
        for r in prom('records_in_total{topic=~"tx.features|tx.scores"}')
    }
    # committed DATA records (read_committed, what the monitor reads), not end offsets: those also
    # count the transaction control records of the exactly-once Flink sink
    committed = {t: kr.committed_counts(t) for t in ("tx.features", "tx.scores")}
    closed = prom("drift_days_closed_total")
    topics = {t: int(c["records"]) for t, c in committed.items()}
    log = kr._text(kr.kubectl("-n", "aml", "logs", "deploy/drift", "--tail", "40",
                              capture_output=True, text=True))  # fmt: skip
    return {
        "records_in_total": in_total,
        "days_closed": float(closed[0]["value"][1]) if closed else None,
        "topic_committed_records": topics,
        "topic_end_offsets": {t: int(c["end_offsets"]) for t, c in committed.items()},
        "read_from_the_start": {t: (in_total.get(t) == topics[t]) for t in topics},
        "note": "the monitor commits no offsets and starts at `earliest`: equal totals mean it "
        "has read every committed record the topic holds (read_committed)",
        "log_tail": log.splitlines()[-10:],
    }


def dashboard_queries(folder: Path | None = None) -> dict[str, dict[str, list[str]]]:
    """{dashboard title: {panel title: [expr, ...]}} from the repo's dashboard JSON (what Grafana
    loads), with Grafana's interval variables replaced."""
    out: dict[str, dict[str, list[str]]] = {}

    def walk(panels: Sequence[Mapping[str, Any]]) -> Any:
        for pnl in panels:
            yield pnl
            yield from walk(pnl.get("panels", []))

    for path in sorted((folder or DASHBOARD_DIR).glob("*.json")):
        doc = json.loads(path.read_text())
        panels: dict[str, list[str]] = {}
        for pnl in walk(doc.get("panels", [])):
            for tgt in pnl.get("targets", []):
                if tgt.get("expr"):
                    expr = tgt["expr"].replace("$__rate_interval", "1m")
                    expr = expr.replace("$__interval", "1m").replace("$__range", "3h")
                    panels.setdefault(pnl.get("title", "?"), []).append(expr)
        out[doc["title"]] = panels
    return out


def check_panels(window: str) -> dict[str, Any]:
    secs = {"m": 60, "h": 3600, "d": 86400}[window[-1]] * int(window[:-1])
    end = time.time()
    result: dict[str, Any] = {}
    for title, panels in dashboard_queries().items():
        rows = {}
        for panel, exprs in panels.items():
            counts = []
            for expr in exprs:
                got = _get(f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode(
                    {"query": expr, "start": end - secs, "end": end, "step": 30}))  # fmt: skip
                counts.append(len(got["data"]["result"]) if got["status"] == "success" else -1)
            rows[panel] = {"series_per_query": counts, "has_data": any(c > 0 for c in counts)}
        result[title] = {
            "panels": rows,
            "with_data": sum(r["has_data"] for r in rows.values()),
            "without_data": [p for p, r in rows.items() if not r["has_data"]],
        }
    return {"window": window, "dashboards": result}


def check_memory(window: str) -> dict[str, Any]:
    requests = requests_by_container(_pods())
    result = prom(
        "max_over_time(container_memory_working_set_bytes"
        f'{{container!="",container!="POD"}}[{window}])'
    )
    peaks = {
        (r["metric"].get("namespace"), r["metric"].get("pod"), r["metric"].get("container")): float(
            r["value"][1]
        )
        for r in result
    }  # fmt: skip
    rows = compare_peaks(peaks, requests)
    return {
        "window": window,
        "source": "prometheus max_over_time(container_working_set) over the window; scrape 30 s",
        "containers": rows,
        "over_request": [r for r in rows if r["over_request"]],
        "pods": pod_sums(rows),
        "pods_over_request": [p for p in pod_sums(rows) if p["over_request"]],
        "containers_without_a_peak": sorted(
            f"{ns}/{pod}/{c}" for (ns, pod, c) in requests if (ns, pod, c) not in peaks
        )[:50],
    }


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "check",
        choices=["forwards", "monitoring", "dashboards", "panels", "drift", "memory", "show"],
    )
    p.add_argument("--window", default="3h")
    args = p.parse_args(argv)
    try:
        if args.check == "show":
            print(OUT.read_text() if OUT.is_file() else "no results yet")
            return 0
        fn = {
            "forwards": check_forwards, "monitoring": check_monitoring,
            "dashboards": check_dashboards, "drift": check_drift,
            "memory": lambda: check_memory(args.window),
            "panels": lambda: check_panels(args.window),
        }[args.check]  # fmt: skip
        section = fn()
    except (EvidenceError, kr.RehearsalError, urllib.error.URLError, OSError) as exc:
        print(f"NOT DONE: {exc}", file=sys.stderr)
        return 1
    _save(args.check, section)
    print(json.dumps(section, indent=2, default=str)[:6000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
