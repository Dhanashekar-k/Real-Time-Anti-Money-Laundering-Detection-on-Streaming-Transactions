"""`make cloud-port-forward` / `make kind-port-forward` (M14): which services, on which ports."""

import re
from pathlib import Path

import pytest
import yaml

from ops import cloud_scale as cs
from ops import port_forward as pf

pytestmark = pytest.mark.unit


def test_the_four_forwards_are_the_ui_the_api_grafana_and_the_flink_ui() -> None:
    got = {f.name: (f.namespace, f.service, f.remote_port) for f in pf.FORWARDS}
    assert got == {
        "ui": ("aml", "ui", 80),
        "api": ("aml", "api", 8000),
        "grafana": ("monitoring", "monitoring-grafana", 80),
        "flink": ("aml", "features-rest", 8081),
    }


def test_every_forwarded_service_is_one_the_charts_make() -> None:
    """The names are not guesses: the ui and api Services come from the review chart, the Flink
    one from the FlinkDeployment's name, Grafana's from the monitoring release's name."""
    import subprocess

    from ops import helm_banks

    out = subprocess.run(
        ["helm", "template", "x", str(cs.HELM_DIR / "review"), "--set", "image.tag=t"],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    services = {
        d["metadata"]["name"]: d["spec"]["ports"][0]["port"]
        for d in yaml.safe_load_all(out)
        if d and d["kind"] == "Service"
    }
    assert services == {"ui": 80, "api": 8000}
    names = {r["name"]: r for r in cs.load_releases(profile="min12")}
    assert "monitoring" in names  # `monitoring-grafana` = <release>-grafana
    flink = (cs.HELM_DIR / "flink-job" / "templates" / "flinkdeployment.yaml").read_text()
    assert "kind: FlinkDeployment\nmetadata:\n  name: features\n" in flink  # `features-rest`
    assert helm_banks.bank_values()  # (the registry loads: nothing else to check here)


def test_the_commands_bind_loopback_only_and_use_the_given_kubeconfig() -> None:
    cfg = Path("/k/scale.config")
    for f in pf.FORWARDS:
        cmd = pf.command(cfg, f)
        assert cmd[:4] == ["kubectl", "--kubeconfig", "/k/scale.config", "port-forward"]
        assert cmd[cmd.index("--address") + 1] == "127.0.0.1"
        assert cmd[-1] == f"{f.local_port}:{f.remote_port}"
        assert f"svc/{f.service}" in cmd and cmd[cmd.index("-n") + 1] == f.namespace
    assert pf.command(cfg, pf.FORWARDS[0], port_offset=100)[-1] == "18180:80"


def test_the_local_ports_do_not_collide_with_each_other_or_with_the_compose_stack() -> None:
    ports = [f.local_port for f in pf.FORWARDS]
    assert len(set(ports)) == len(ports)
    assert not set(ports) & {3000, 5173, 8000, 8081, 9090, 5432, 19092}  # the local stack's


def _compose_host_ports() -> set[int]:
    """Every host port docker-compose.yml publishes (`"127.0.0.1:18081:18081"`, `"5432:5432"`)."""
    text = (pf.ROOT / "infra" / "compose" / "docker-compose.yml").read_text()
    return {int(m.group(1)) for m in re.finditer(r'^\s*-\s*"?(?:[\d.]+:)?(\d+):\d+"?', text, re.M)}


def test_no_forward_takes_a_host_port_the_compose_stack_publishes() -> None:
    """D105: the Flink UI forward sat on 18081, the compose schema registry's host port."""
    taken = _compose_host_ports()
    assert {18081, 18101, 5432} <= taken  # the reader finds the ports it is meant to find
    mine = {f.name: f.local_port for f in (*pf.FORWARDS, *pf.OPTIONAL)}
    assert not {n: p for n, p in mine.items() if p in taken}
    assert pf.FORWARDS[-1].name == "flink" and mine["flink"] == 18082


def test_the_settings_schema_registry_port_is_not_a_forward() -> None:
    from stream import settings

    port = int(settings.SCHEMA_REGISTRY.rsplit(":", 1)[1])
    assert port not in {f.local_port for f in (*pf.FORWARDS, *pf.OPTIONAL)}


def test_kind_full_reads_the_flink_forward_it_is_given() -> None:
    from ops import kind_full

    flink = next(f for f in pf.FORWARDS if f.name == "flink")
    assert kind_full.FLINK == f"http://127.0.0.1:{flink.local_port}"


def test_only_selects_and_rejects_unknown_names() -> None:
    assert [f.name for f in pf.select(["api", "ui"])] == ["api", "ui"]
    assert [f.name for f in pf.select(None)] == ["ui", "api", "grafana", "flink"]
    with pytest.raises(ValueError, match="unknown"):
        pf.select(["nope"])


def test_it_refuses_without_a_cluster(tmp_path) -> None:
    with pytest.raises(ValueError, match="does not exist"):
        pf.check_kubeconfig("eks", {"eks": tmp_path / "missing"})
    with pytest.raises(ValueError, match="target"):
        pf.check_kubeconfig("gke", {"eks": tmp_path})


def test_the_grafana_hint_is_a_command_not_the_password() -> None:
    hint = pf.grafana_password_command(Path("/k/c"))
    assert "get secret monitoring-grafana" in hint and "base64 -d" in hint
    assert "admin-password" in hint  # the name of the key, not its value


def test_the_make_targets_exist_and_are_named_for_what_they_touch() -> None:
    text = (cs.ROOT / "Makefile").read_text()
    for target in (
        "cloud-llm-secret",
        "cloud-port-forward",
        "kind-llm-secret",
        "kind-port-forward",
    ):
        assert f"\n{target}:" in text, target
        assert target in text.split(".PHONY")[1].split("\n\n")[0]
    # the AWS-touching ones are cloud-*, and the secret one needs a terminal to confirm
    block = text.split("\ncloud-llm-secret:")[1].split("\n\n")[0]
    assert "$(cloud_scale_guard)" in block and "banner llm-secret" in block
    assert "ops.llm_secret --target eks" in block
    assert "--target kind" in text.split("\nkind-llm-secret:")[1].split("\n\n")[0]
