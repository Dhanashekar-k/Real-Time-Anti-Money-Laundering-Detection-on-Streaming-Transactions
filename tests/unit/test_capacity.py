"""The capacity check (M14): requests against allocatable per node group, from the manifests only.

The first tests are the arithmetic on small made-up Pods; the last ones recompute the committed
`results/M14/node_budget_<profile>.json` from the charts, so a chart edit that changes what a
profile needs fails here until the script is run again (the same idea as the Kafka disk budget)."""

import json
import shutil
from decimal import Decimal

import pytest

from ops import capacity as cap
from ops import cloud_scale as cs
from ops import node_budget as nb

pytestmark = pytest.mark.unit
needs_helm = pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed")


def pod(name, cpu, mem, group="apps", tolerates=(), spread=None):
    return cap.Pod(name, cpu, mem, group, "test", tuple(tolerates), spread)


# --- allocatable --------------------------------------------------------------


def test_the_m7i_estimate_is_the_one_ops_node_budget_used() -> None:
    assert cap.allocatable("m7i-flex.large") == {"cpu_m": 1930, "memory_mi": 7108}
    assert nb.ALLOCATABLE == {"cpu_m": 1930, "memory_mi": 7108}


def test_the_c7i_node_has_4_gib_and_the_same_reservations() -> None:
    a = cap.allocatable("c7i-flex.large")
    assert a["cpu_m"] == 1930
    assert a["memory_mi"] == int(0.95 * 4 * 1024) - (255 + 11 * 29) - 100 == 3217


# --- placement ----------------------------------------------------------------


def test_a_pod_that_fits_no_node_is_reported_even_when_the_groups_sum_would_fit() -> None:
    """Two 1.2-CPU pods on two nodes with 1.77 CPU free each: the sum (2.4) fits 3.5, each node
    takes one; a third 1.2 does not fit anywhere although 1.1 CPU is left in total."""
    groups = {"apps": (2, "c7i-flex.large")}
    nodes, unplaced = cap.place(
        [pod("a", 1200, 100), pod("b", 1200, 100), pod("c", 1200, 100)], groups, monitoring=False
    )
    assert [p.name for p in unplaced] == ["c"]
    assert sum(len(n.pods) for n in nodes["apps"]) == 2


def test_worst_fit_spreads_and_first_fit_is_the_fallback() -> None:
    groups = {"apps": (2, "c7i-flex.large")}
    nodes, unplaced = cap.place([pod("a", 100, 1000), pod("b", 100, 900)], groups, monitoring=False)
    assert not unplaced and [len(n.pods) for n in nodes["apps"]] == [1, 1]  # spread, not packed
    # 1.5 GiB pods: two fit on a node (3,217 MiB minus the DaemonSets), so four fit on two nodes
    four = [pod(f"p{i}", 10, 1500) for i in range(4)]
    assert cap.place(four, groups, monitoring=False)[1] == []
    five = [pod(f"p{i}", 10, 1500) for i in range(5)]
    assert len(cap.place(five, groups, monitoring=False)[1]) == 1


def test_a_tainted_group_takes_only_pods_that_tolerate_it() -> None:
    groups = {"system": (1, "m7i-flex.large"), "kafka": (1, "m7i-flex.large")}
    plain = pod("no-toleration", 100, 100, "kafka")
    ok = pod("broker", 100, 100, "kafka", tolerates=("kafka",))
    _, unplaced = cap.place([plain, ok], groups, monitoring=False)
    assert [p.name for p in unplaced] == ["no-toleration"]
    # a pod with no group is counted on `system`
    nodes, unplaced = cap.place([pod("coredns", 100, 70, None)], groups, monitoring=False)
    assert not unplaced and nodes["system"][0].pods[0].name == "coredns"


def test_pods_with_a_spread_key_go_on_different_nodes() -> None:
    groups = {"kafka": (3, "m7i-flex.large")}
    brokers = [pod(f"b{i}", 100, 100, "kafka", ("kafka",), "kafka-broker") for i in range(3)]
    nodes, unplaced = cap.place(brokers, groups, monitoring=False)
    assert not unplaced and [len(n.pods) for n in nodes["kafka"]] == [1, 1, 1]
    two_nodes = {"kafka": (2, "m7i-flex.large")}
    assert len(cap.place(brokers, two_nodes, monitoring=False)[1]) == 1


def test_daemonsets_are_taken_off_every_node_and_node_exporter_only_with_monitoring() -> None:
    with_mon = sum(c for c, _ in cap.daemonset_per_node(True).values())
    without = sum(c for c, _ in cap.daemonset_per_node(False).values())
    assert with_mon - without == 10
    nodes, _ = cap.place([], {"apps": (2, "c7i-flex.large")}, monitoring=True)
    assert all(n.free_cpu == 1930 - with_mon for n in nodes["apps"])


# --- reading manifests --------------------------------------------------------


def test_a_flink_deployment_is_one_job_manager_and_parallelism_over_slots_task_managers() -> None:
    fd = {
        "kind": "FlinkDeployment",
        "metadata": {"name": "features"},
        "spec": {
            "flinkConfiguration": {"taskmanager.numberOfTaskSlots": "2"},
            "jobManager": {"resource": {"cpu": 0.25, "memory": "1024m"}},
            "taskManager": {"resource": {"cpu": 1.4, "memory": "5g"}},
            "job": {"parallelism": 5},
            "podTemplate": {
                "spec": {
                    "nodeSelector": {"group": "flink"},
                    "tolerations": [{"key": "dedicated", "value": "flink"}],
                }
            },
        },
    }
    pods = cap.pods_from_docs("flink-job", [fd])
    assert [p.name.split("/")[1] for p in pods] == [
        "jobmanager", "taskmanager-1", "taskmanager-2", "taskmanager-3",
    ]  # fmt: skip
    assert pods[0].cpu_m == 250 and pods[0].memory_mi == 1024
    assert pods[1].cpu_m == 1400 and pods[1].memory_mi == 5120
    assert {p.group for p in pods} == {"flink"} and pods[1].tolerates == ("flink",)


def test_only_the_replay_stage_counts_jobs() -> None:
    job = {
        "kind": "Job",
        "metadata": {"name": "seed"},
        "spec": {
            "template": {
                "spec": {
                    "containers": [{"resources": {"requests": {"cpu": "10m", "memory": "32Mi"}}}]
                }
            }
        },
    }
    assert cap.pods_from_docs("postgres", [job]) == []
    assert len(cap.pods_from_docs("replayer", [job], jobs=True)) == 1


def test_a_container_without_requests_counts_zero_and_says_so() -> None:
    kafka = {
        "kind": "Kafka",
        "metadata": {"name": "aml"},
        "spec": {"kafka": {}, "entityOperator": {"topicOperator": {}}},
    }
    (p,) = cap.pods_from_docs("kafka", [kafka])
    assert (p.cpu_m, p.memory_mi) == (0, 0) and "best effort" in p.note


# --- choosing and cost --------------------------------------------------------


def _doc(placed=True, headroom=True, quota=True) -> dict:
    return {"every_pod_placed": placed, "every_group_has_headroom": headroom, "within_quota": quota}


def test_the_smallest_profile_with_headroom_inside_the_quota_wins() -> None:
    docs = {"min12": _doc(), "q16": _doc(), "full24": _doc(quota=False)}
    assert cap.choose(docs) == "min12"
    assert cap.choose({**docs, "min12": _doc(headroom=False)}) == "q16"
    assert cap.choose({**docs, "min12": _doc(placed=False), "q16": _doc(headroom=False)}) is None


def test_the_cost_is_the_cost_tables_plus_the_postgres_volume() -> None:
    table = cs.cost_table()["profiles"] if "profiles" in cs.cost_table() else cs.cost_table()
    for profile in ("min12", "q16", "full24"):
        got = cap.cost(profile)["usd_per_hour"]
        base = Decimal(got["total"])
        row = table[profile]["usd_per_hour"] if profile in table else None
        if row:
            assert str(base) == row["total"]
        assert Decimal(got["total_with_postgres_pvc"]) == base + Decimal(got["postgres_pvc_10gb"])
    assert "ESTIMATE" in cap.cost("min12")["kind"]


# --- the committed results ----------------------------------------------------


def _committed(profile: str) -> dict:
    return json.loads((cs.ROOT / "results" / "M14" / f"node_budget_{profile}.json").read_text())


def _same(a: dict, b: dict) -> None:
    drop = ("git_sha", "timestamp", "with_one_replayer_job_per_bank")
    assert {k: v for k, v in a.items() if k not in drop} == {
        k: v for k, v in b.items() if k not in drop
    }


@needs_helm
@pytest.mark.parametrize("profile", ["min12", "q16", "full24"])
def test_the_committed_budget_is_what_the_charts_need_today(profile) -> None:
    _same(cap.capacity(profile), _committed(profile))


@pytest.mark.parametrize("profile", ["min12", "q16", "full24"])
def test_the_committed_budgets_say_what_they_are(profile) -> None:
    doc = _committed(profile)
    assert doc["vcpus"] == cs.profile_vcpus(profile) and doc["vcpu_quota"] == 16
    assert any("not measured" in c or "nothing here is measured" in c for c in doc["caveats"])
    assert "ESTIMATE" in doc["cost"]["kind"]
    assert doc["headroom_rule_percent"] == {"cpu": 10, "memory": 15}
    # no profile may put a Pod that fits nowhere into a "fits" verdict
    assert (doc["unplaced_pods"] == []) == doc["every_pod_placed"]
    if not doc["within_quota"]:
        assert doc["verdict"] == "OVER THE vCPU QUOTA"


def test_an_init_container_larger_than_the_containers_sets_the_pod_request() -> None:
    big_init = {"resources": {"requests": {"cpu": "300m", "memory": "512Mi"}}}
    small = {"resources": {"requests": {"cpu": "100m", "memory": "64Mi"}}}
    assert cap._reqs([small], [big_init]) == (300, 512)
    assert cap._reqs([small, small], [big_init]) == (300, 512)  # containers sum 200m / 128Mi
    assert cap._reqs([small, small], None) == (200, 128)


def test_a_namespace_of_the_monitoring_release_counts_as_ours_at_teardown() -> None:
    assert "monitoring" in cs.OURS_NAMESPACES


@needs_helm
@pytest.mark.parametrize("profile", ["min12", "q16", "full24"])
def test_pod_counts_and_the_tightest_node_are_reported(profile) -> None:
    for g in _committed(profile)["groups"].values():
        assert g["pod_count_ok"] and g["pods_per_node_max"] <= cap.MAX_PODS
        assert g["tightest_node_headroom_percent"]["cpu"] >= 0
