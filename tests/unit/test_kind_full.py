"""The arithmetic of the kind evidence (M14 part 2): requests, peaks and what is over."""

import pytest

from ops import kind_full as kf

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("q", "mi"),
    [("384Mi", 384), ("1Gi", 1024), ("512Ki", 0.5), ("100M", 100e6 / 2**20), ("1048576", 1.0),
     (None, 0.0), ("", 0.0)],
)  # fmt: skip
def test_memory_quantities(q, mi) -> None:
    assert kf.quantity_mi(q) == pytest.approx(mi)


def _pods() -> dict:
    def pod(ns, name, **containers):
        return {
            "metadata": {"namespace": ns, "name": name},
            "spec": {"containers": [
                {"name": c, "resources": {"requests": {"memory": r}, "limits": {"memory": lim}}
                 if r else {}}
                for c, (r, lim) in containers.items()
            ]},
        }  # fmt: skip

    return {"items": [
        pod("aml", "scorer-1", scorer=("1024Mi", "1024Mi")),
        pod("monitoring", "grafana-1", grafana=("200Mi", "200Mi"), sidecar=("48Mi", "48Mi")),
        pod("aml", "besteffort-1", main=(None, None)),
    ]}  # fmt: skip


def test_requests_are_read_per_container_and_a_missing_request_is_zero() -> None:
    req = kf.requests_by_container(_pods())
    assert req[("aml", "scorer-1", "scorer")] == {"request_mi": 1024.0, "limit_mi": 1024.0}
    assert req[("aml", "besteffort-1", "main")] == {"request_mi": 0.0, "limit_mi": None}


def test_a_peak_over_the_request_is_flagged_and_a_peak_under_it_is_not() -> None:
    req = kf.requests_by_container(_pods())
    peaks = {
        ("aml", "scorer-1", "scorer"): 1100 * kf.MIB,
        ("monitoring", "grafana-1", "grafana"): 150 * kf.MIB,
        ("aml", "besteffort-1", "main"): 5 * kf.MIB,
        ("kube-system", "gone-1", "x"): 9 * kf.MIB,  # not in kubectl's list: skipped
    }
    rows = {r["container"]: r for r in kf.compare_peaks(peaks, req)}
    assert set(rows) == {"scorer", "grafana", "main"}
    assert rows["scorer"]["over_request"] and rows["scorer"]["share_of_limit"] == pytest.approx(
        1.074, 0.001
    )
    assert not rows["grafana"]["over_request"] and rows["grafana"]["peak_mi"] == 150.0
    assert rows["main"]["over_request"]  # best effort: any use is over a request of 0
    assert rows["main"]["share_of_limit"] is None


def test_a_pod_is_judged_on_the_sum_of_its_containers() -> None:
    rows = [
        {"namespace": "monitoring", "pod": "grafana-1", "peak_mi": 150.0, "request_mi": 200.0},
        {"namespace": "monitoring", "pod": "grafana-1", "peak_mi": 60.0, "request_mi": 48.0},
    ]
    (pod,) = kf.pod_sums(rows)
    assert pod["sum_of_peaks_mi"] == 210.0 and pod["sum_of_requests_mi"] == 248.0
    assert not pod["over_request"]  # one sidecar is over its own request, the pod is not


def test_the_module_calls_no_aws_and_goes_through_the_kind_guard() -> None:
    from pathlib import Path

    src = Path(kf.__file__).read_text()
    assert "boto3" not in src and "aws " not in src.lower().replace("no aws", "")
    assert "kr.kubectl(" in src  # every cluster call is the kind-only wrapper
    assert '"kubectl"' not in src


def test_every_dashboard_panel_query_is_found_in_the_repos_dashboards() -> None:
    found = kf.dashboard_queries()
    assert set(found) == {"Pipeline", "Drift"}
    assert sum(len(p) for p in found.values()) >= 20
    flat = [e for panels in found.values() for exprs in panels.values() for e in exprs]
    assert flat and all("$__" not in e for e in flat)  # Grafana's variables are replaced


# --- the draft-worker check (pure parts) ----------------------------------------------------------


def test_count_matching_lines_counts_lines_not_matches_and_never_returns_text():
    pre = "sk-ant-"  # built here so that no key-shaped literal sits in the repo
    text = f"ok\nkey {pre}api03-ABCDEFGH12345 here\n{pre}xx\n{pre}aaaaaaaaaa {pre}bbbbbbbbbb\n"
    assert kf.count_matching_lines(text, kf.KEY_SHAPE) == 2  # the 2-character one is no key
    assert kf.count_matching_lines("", kf.KEY_SHAPE) == 0


def test_auth_error_pattern_finds_a_401_and_not_a_number_that_contains_one():
    assert kf.count_matching_lines("HTTP 401 Unauthorized", kf.AUTH_ERROR) == 1
    assert kf.count_matching_lines('{"type": "authentication_error"}', kf.AUTH_ERROR) == 1
    assert kf.count_matching_lines("invalid x-api-key", kf.AUTH_ERROR) == 1
    assert kf.count_matching_lines("took 14012 ms, cost 0.4010", kf.AUTH_ERROR) == 0


def test_spend_against_cap_reports_the_overshoot_instead_of_hiding_it():
    over = kf.spend_against_cap(0.501862, 0.50)
    assert over["reached_cap"] is True
    assert over["over_cap_usd"] == 0.001862
    under = kf.spend_against_cap(0.38, 0.50)
    assert under["reached_cap"] is False and under["over_cap_usd"] == 0.0
