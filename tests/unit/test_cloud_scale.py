"""ops/cloud_scale.py: profiles, the quota arithmetic, the image guard, the leftover classifier and
the cost arithmetic. AWS is never called."""

import json
import re
import subprocess
from decimal import Decimal
from pathlib import Path

import pytest

from ops import cloud_scale as cs

pytestmark = pytest.mark.unit


def test_profiles_use_only_the_allowed_types_and_the_agreed_sizes() -> None:
    for groups in cs.NODE_PROFILES.values():
        assert {t for _, t in groups.values()} <= set(cs.ALLOWED_TYPES)
        assert set(groups) == {"system", "kafka", "flink", "apps"} or groups == {}
    assert (cs.profile_nodes("q16"), cs.profile_vcpus("q16")) == (8, 16)
    assert (cs.profile_nodes("min12"), cs.profile_vcpus("min12")) == (6, 12)
    assert (cs.profile_nodes("full24"), cs.profile_vcpus("full24")) == (12, 24)
    assert cs.NODE_PROFILES["q16"]["apps"] == (2, "c7i-flex.large")
    assert cs.NODE_PROFILES["min12"]["kafka"][0] == 1  # one broker: RF 1, a stated limitation
    assert cs.PROFILE_PLATFORM["min12"]["replication_factor"] == 1
    assert cs.PROFILE_PLATFORM["q16"]["min_isr"] == 2
    with pytest.raises(ValueError):
        cs.profile_vcpus("nope")


def _instance(state: str, cores: int, threads: int, project: str | None) -> dict:
    inst = {"State": {"Name": state}, "CpuOptions": {"CoreCount": cores, "ThreadsPerCore": threads}}
    if project:
        inst["Tags"] = [{"Key": "project", "Value": project}]
    return inst


def test_running_vcpus_counts_live_instances_by_project() -> None:
    answer = {
        "Reservations": [
            {
                "Instances": [
                    _instance("running", 1, 2, "edgarqa"),
                    _instance("pending", 2, 2, None),
                    _instance("stopped", 4, 2, "edgarqa"),  # not counted
                    _instance("terminated", 1, 2, "stream-aml"),
                ]
            }
        ]
    }
    total, by = cs.running_vcpus(answer)
    assert total == 6 and by == {"edgarqa": 2, "untagged": 4}
    assert cs.running_vcpus({}) == (0, {})
    assert cs.quota_vcpus({"Quota": {"Value": 16.0}}) == 16


def test_q16_needs_the_whole_quota_and_the_refusal_suggests_min12() -> None:
    ok, msg = cs.fit("q16", 16, 0)
    assert ok and "fits" in msg
    ok, msg = cs.fit("q16", 16, 2)  # edgarqa has one 2-vCPU instance
    assert not ok and "DOES NOT FIT" in msg and "PROFILE=min12" in msg
    ok, msg = cs.fit("min12", 16, 4)
    assert ok
    ok, msg = cs.fit("min12", 16, 8)
    assert not ok and "no profile fits" in msg
    ok, msg = cs.fit("full24", 16, 0)
    assert not ok and "PROFILE=q16" in msg


def test_image_guard_wants_the_head_sha_on_every_repository() -> None:
    head = "a" * 40
    repos = ["replayer", "scorer"]
    assert cs.tag_problems(repos, {"replayer": [head], "scorer": ["b" * 40, head]}, head) == []
    out = cs.tag_problems(repos, {"replayer": [head], "scorer": ["b" * 40]}, head)
    assert len(out) == 1 and out[0].startswith("scorer: no image tagged aaaaaaaaaaaa")
    assert "no tags" in cs.tag_problems(["x"], {}, head)[0]


def test_teardown_classifier_says_clean_only_without_leftovers() -> None:
    clean, lines = cs.classify([])
    assert clean and lines == []
    found = [cs.Leftover("ebs", "vol-1", "available"), cs.Leftover("s3", "state-bucket")]
    clean, lines = cs.classify(found, expected_permanent=["state-bucket"])
    assert not clean
    assert any(line.startswith("LEFTOVER ebs: vol-1") for line in lines)
    assert any("expected (ttl=permanent) s3: state-bucket" in line for line in lines)
    assert cs.classify(found[1:], expected_permanent=["state-bucket"])[0]


# --- teardown-check asks the live state of what the tagging API lists (D105) ---------------------

ACCT = "arn:aws:ec2:us-east-2:111122223333"


def _listed(*arns: str) -> dict:
    tags = [{"Key": "project", "Value": "stream-aml"}, {"Key": "stack", "Value": "scale"}]
    return {"ResourceTagMappingList": [{"ResourceARN": a, "Tags": tags} for a in arns]}


def _not_found(what: str) -> subprocess.CalledProcessError:
    return subprocess.CalledProcessError(
        254, "aws", stderr=f"An error occurred ({what}.NotFound) when calling the Describe call"
    )


def _fake_aws(tagged: dict, instances: dict, enis: dict):
    """The calls teardown-check makes. `instances`/`enis`: id -> state, or an exception to raise."""

    def answer(table, key, wrap):
        def one(ident):
            got = table.get(ident, _not_found(key))
            if isinstance(got, Exception):
                raise got
            return wrap(ident, got)

        return one

    def fake(*args, quiet=False):
        call = args[1]
        if call == "get-resources":
            return tagged
        if call == "describe-instances":
            state = answer(instances, "InvalidInstanceID", lambda i, st: st)(args[3])
            return {"Reservations": [{"Instances": [{"State": {"Name": state}}]}]}
        if call == "describe-network-interfaces" and "--network-interface-ids" in args:
            status = answer(enis, "InvalidNetworkInterfaceID", lambda i, st: st)(args[3])
            return {"NetworkInterfaces": [{"Status": status}]}
        return {
            "list-clusters": {"clusters": []}, "describe-volumes": {"Volumes": []},
            "describe-nat-gateways": {"NatGateways": []}, "describe-vpcs": {"Vpcs": []},
            "describe-load-balancers": {"LoadBalancers": []},
            "describe-addresses": {"Addresses": []}, "describe-log-groups": {"logGroups": []},
            "list-training-jobs": {"TrainingJobSummaries": []},
            "list-processing-jobs": {"ProcessingJobSummaries": []},
        }[call]  # fmt: skip

    return fake


def test_a_listed_instance_that_is_terminated_or_gone_and_an_eni_not_found_are_not_leftovers(
    monkeypatch, capsys
) -> None:
    """The 2026-12-06 NOT CLEAN: 4 instances and 1 ENI the tagging API still listed."""
    tagged = _listed(
        f"{ACCT}:instance/i-0aaa", f"{ACCT}:instance/i-0bbb", f"{ACCT}:network-interface/eni-0ccc"
    )
    fake = _fake_aws(tagged, {"i-0aaa": "terminated"}, {})  # i-0bbb and eni-0ccc: NotFound
    monkeypatch.setattr(cs, "_aws", fake)
    assert cs.teardown_check("scale") == 0
    out = capsys.readouterr().out
    assert "CLEAN (stack=scale)" in out and "NOT CLEAN" not in out
    assert out.count("not a leftover (listed, but gone when asked)") == 3
    assert "instance/i-0aaa" in out and "network-interface/eni-0ccc" in out


def test_a_listed_instance_that_still_runs_is_still_a_leftover(monkeypatch, capsys) -> None:
    tagged = _listed(f"{ACCT}:instance/i-0aaa", f"{ACCT}:instance/i-0bbb")
    monkeypatch.setattr(
        cs, "_aws", _fake_aws(tagged, {"i-0aaa": "running", "i-0bbb": "stopped"}, {})
    )
    assert cs.teardown_check("scale") == 1
    out = capsys.readouterr().out
    assert "NOT CLEAN (stack=scale)" in out
    assert "LEFTOVER ec2:instance: instance/i-0aaa" in out
    assert "LEFTOVER ec2:instance: instance/i-0bbb" in out  # stopped still has its EBS volume


def test_a_state_that_cannot_be_read_is_not_taken_for_gone(monkeypatch, capsys) -> None:
    denied = subprocess.CalledProcessError(254, "aws", stderr="AccessDenied")
    tagged = _listed(f"{ACCT}:instance/i-0aaa", f"{ACCT}:network-interface/eni-0ccc")
    monkeypatch.setattr(cs, "_aws", _fake_aws(tagged, {"i-0aaa": denied}, {"eni-0ccc": denied}))
    assert cs.teardown_check("scale") == 1
    assert "NOT CLEAN" in capsys.readouterr().out
    assert cs.live_state(cs.Leftover("ec2:instance", "instance/i-0aaa")) == "unknown"


def test_only_instances_and_enis_are_asked_and_a_volume_is_never_dropped() -> None:
    asked = []

    def live(item):
        asked.append(item.kind)
        return cs.GONE

    found = [
        (cs.Leftover("ec2:instance", "instance/i-1", stack="scale"), "session"),
        (cs.Leftover("ec2:volume", "volume/vol-1", stack="scale"), "session"),
        (cs.Leftover("eks:cluster", "stream-aml-scale", stack="scale"), "session"),
    ]
    still, dropped = cs.without_the_gone(found, live)
    assert asked == ["ec2:instance"]
    assert [f.name for f, _ in still] == ["volume/vol-1", "stream-aml-scale"]
    assert len(dropped) == 1 and "i-1" in dropped[0]


def test_cost_arithmetic_refuses_missing_prices_and_adds_the_parts() -> None:
    with pytest.raises(ValueError, match="prices not filled in"):
        cs.cost_per_hour(
            "q16",
            node_disk_gb=20,
            kafka_pvc_gb=100,
            pvcs=3,
            prices={**cs.PRICES, "ecr_gb_month": None},
        )
    prices = {
        "m7i-flex.large": Decimal("0.10"),
        "c7i-flex.large": Decimal("0.08"),
        "eks_control_plane": Decimal("0.10"),
        "ebs_gp3_gb_month": Decimal("0.073"),
        "public_ipv4_hour": Decimal("0.005"),
    }
    out = cs.cost_per_hour("q16", node_disk_gb=20, kafka_pvc_gb=100, pvcs=3, prices=prices)
    assert out["nodes"] == Decimal("0.7600")  # 6 x 0.10 + 2 x 0.08
    assert out["public_ipv4"] == Decimal("0.0400")  # 8 nodes
    assert out["ebs"] == Decimal("0.0460")  # (8 x 20 + 3 x 100) GB x 0.073 / 730, rounded
    assert out["total"] == out["nodes"] + out["eks_control_plane"] + out["ebs"] + out["public_ipv4"]


def test_cost_table_uses_cited_prices_and_marks_itself_an_estimate() -> None:
    table = cs.cost_table()
    assert table["kind"].startswith("estimate") and table["prices_read_on"] == "2026-12-03"
    assert set(table["price_sources"]) <= set(table["prices_usd"])
    assert all(v is not None for v in cs.PRICES.values())
    q16 = table["profiles"]["q16"]
    assert q16["nodes"] == 8 and q16["vcpus"] == 16
    assert float(q16["usd_per_hour"]["total"]) > float(
        table["profiles"]["min12"]["usd_per_hour"]["total"]
    )
    assert "cross-AZ data transfer" in table["not_included"]


def test_banners_say_what_bills_and_the_profile() -> None:
    lines = cs.banner_lines("up", "q16")
    text = "\n".join(lines)
    assert "q16" in text and "16 vCPUs" in text and "BILLS" in text and "estimate" in text
    assert "wait for the PVCs and EBS volumes to go" in "\n".join(cs.banner_lines("down", "min12"))
    with pytest.raises(KeyError):
        cs.banner_lines("nope", "q16")


def test_tagged_leftovers_keep_only_billable_things_and_honour_permanent() -> None:
    answer = {
        "ResourceTagMappingList": [
            {
                "ResourceARN": "arn:aws:ec2:us-east-2:111122223333:volume/vol-1",
                "Tags": [{"Key": "ttl", "Value": "session"}],
            },
            {
                "ResourceARN": "arn:aws:s3:::state-bucket",
                "Tags": [{"Key": "ttl", "Value": "permanent"}],
            },
            {"ResourceARN": "arn:aws:iam::111122223333:role/x", "Tags": []},
            {"ResourceARN": "arn:aws:ec2:us-east-2:111122223333:subnet/subnet-1", "Tags": []},
        ]
    }
    found = cs.tagged_leftovers(answer)
    assert [f.kind for f, _ in found] == ["ec2:volume", "s3"]
    clean, lines, _ = cs.verdict(found)
    assert not clean and any("vol-1" in line for line in lines)
    assert cs.verdict(found[1:])[0] is True
    assert cs.arn_kind("arn:aws:eks:us-east-2:111122223333:nodegroup/c/n/uuid") == (
        "eks",
        "nodegroup",
    )


def _tagged(arn: str, **tags: str) -> dict:
    return {"ResourceARN": arn, "Tags": [{"Key": k, "Value": v} for k, v in tags.items()]}


def test_clean_means_nothing_of_the_scale_stack_is_left_and_other_stacks_are_kept() -> None:
    answer = {
        "ResourceTagMappingList": [
            _tagged("arn:aws:s3:::stream-aml-glue-111122223333", ttl="session", stack="glue"),
            _tagged(
                "arn:aws:s3:::stream-aml-tfstate-111122223333", ttl="permanent", stack="bootstrap"
            ),
            _tagged("arn:aws:logs:us-east-2:111122223333:log-group:/aws-glue/jobs/x", stack="glue"),
        ]
    }
    found = cs.tagged_leftovers(answer)
    assert {f.stack for f, _ in found} == {"glue", "bootstrap"}
    clean, lines, kept = cs.verdict(found)  # the default judges stack=scale
    assert clean and lines == []
    assert [k.stack for k in kept] == ["glue", "bootstrap", "glue"]
    # a scale resource next to them is a leftover, whatever else is kept
    scale = cs.Leftover("ec2:volume", "vol-1", "available", stack="scale")
    clean, lines, kept = cs.verdict([*found, (scale, "session")])
    assert not clean and any("vol-1" in x for x in lines) and len(kept) == 3
    # judging the glue stack instead
    clean, lines, kept = cs.verdict(found, stack="glue")
    assert not clean and len(lines) == 2 and [k.stack for k in kept] == ["bootstrap"]
    assert len(cs.verdict(found, stack="all")[2]) == 0


def test_a_resource_without_a_stack_tag_is_a_leftover_unless_it_is_a_known_kept_bucket() -> None:
    """Before cloud-glue-up applies the new tag, the Glue bucket has none: its name says what it is.
    Anything else with no stack could be the scale stack's (a launch-template volume): judged."""
    answer = {
        "ResourceTagMappingList": [
            _tagged("arn:aws:s3:::stream-aml-glue-111122223333", ttl="session"),
            _tagged("arn:aws:ec2:us-east-2:111122223333:volume/vol-9", ttl="session"),
        ]
    }
    found = cs.tagged_leftovers(answer)
    assert [f.stack for f, _ in found] == ["glue", ""]
    clean, lines, kept = cs.verdict(found)
    assert not clean and len(lines) == 1 and "vol-9" in lines[0]
    assert [k.name for k in kept] == ["stream-aml-glue-111122223333"]


def test_kept_resources_are_listed_with_their_monthly_cost() -> None:
    bucket = cs.Leftover("s3", "stream-aml-glue-x", stack="glue")
    line = cs.kept_line(bucket, 200 * 2**30)
    assert "kept (stack glue)" in line and "200.00 GiB" in line and "$4.60/month" in line
    assert "size not read" in cs.kept_line(bucket, None)
    role = cs.Leftover("eks:cluster", "c", stack="glue")
    assert "not billed while idle" in cs.kept_line(role, None)
    logs = cs.Leftover("logs:log-group", "/aws-glue/x", stack="glue")
    assert "$0.03/month" in cs.kept_line(logs, None, stored_bytes=10**9)


def test_helm_args_pin_the_image_tag_and_use_local_chart_paths(tmp_path) -> None:
    release = {
        "name": "apps",
        "chart": "apps",
        "namespace": "aml",
        "values": ["profiles/q16.yaml"],
        "image_tag": True,
        "timeout": "10m",
    }
    args = cs.helm_install_args(release, sha="a" * 40, registry="reg.example", kubeconfig=tmp_path)
    assert args[:4] == ["helm", "upgrade", "--install", "apps"]
    assert str(cs.HELM_DIR / "apps") in args and str(cs.HELM_DIR / "profiles/q16.yaml") in args
    assert "image.tag=" + "a" * 40 in args and "image.registry=reg.example" in args
    assert args[args.index("--timeout") + 1] == "10m" and "--wait" in args
    upstream = {
        "name": "cm",
        "chart": "jetstack/cert-manager",
        "version": "v1.21.3",
        "namespace": "cm",
    }
    up = cs.helm_install_args(upstream, sha="a" * 40, registry="r", kubeconfig=tmp_path)
    assert "jetstack/cert-manager" in up and up[up.index("--version") + 1] == "v1.21.3"
    assert not any(a.startswith("image.") for a in up)


def test_uninstall_is_the_reverse_of_install_and_the_waits_fail_closed() -> None:
    releases = [{"name": n} for n in ("operator", "kafka", "apps")]
    assert [r["name"] for r in cs.uninstall_order(releases)] == ["apps", "kafka", "operator"]
    assert cs.volumes_left({"Volumes": []}) == [] and cs.pvcs_left({"items": []}) == []
    tag = [{"Key": "project", "Value": "stream-aml"}]
    assert cs.volumes_left(
        {"Volumes": [{"VolumeId": "vol-1", "State": "available", "Tags": tag}]}
    ) == ["vol-1 (available)"]
    pvc = {"metadata": {"namespace": "kafka", "name": "data-0"}}
    assert cs.pvcs_left({"items": [pvc]}) == ["kafka/data-0"]


def test_wait_volumes_returns_nonzero_on_timeout_so_make_does_not_destroy(monkeypatch) -> None:
    import subprocess

    class Done:
        stdout = json.dumps({"items": [{"metadata": {"namespace": "k", "name": "p"}}]})

    monkeypatch.setattr(cs.subprocess, "run", lambda *a, **k: Done())
    monkeypatch.setattr(cs, "_aws", lambda *a, **k: {"Volumes": []})
    assert cs.wait_volumes(timeout_s=-1, poll_s=0) == 1
    Done.stdout = json.dumps({"items": []})
    assert cs.wait_volumes(timeout_s=5, poll_s=0) == 0
    assert subprocess is not None


def test_load_releases_refuses_a_missing_or_empty_file(tmp_path) -> None:
    with pytest.raises(SystemExit, match="do not exist|does not exist"):
        cs.load_releases(tmp_path / "releases.yaml")
    empty = tmp_path / "e.yaml"
    empty.write_text("releases: []\n")
    with pytest.raises(SystemExit, match="no releases"):
        cs.load_releases(empty)
    bad = tmp_path / "b.yaml"
    bad.write_text("releases:\n  - name: x\n")
    with pytest.raises(SystemExit, match="missing"):
        cs.load_releases(bad)


def test_image_check_refuses_when_ecr_lacks_head(monkeypatch, capsys) -> None:
    monkeypatch.setattr(cs, "_git_head", lambda: "a" * 40)
    monkeypatch.setattr(cs, "load_images", lambda *a: [{"name": "scorer"}, {"name": "alerts"}])
    tags = {"stream-aml/scorer": ["a" * 40], "stream-aml/alerts": ["b" * 40]}
    monkeypatch.setattr(cs, "ecr_tags", lambda repo: tags[repo])
    assert cs.check_images() == 1
    assert "stream-aml/alerts: no image tagged aaaaaaaaaaaa" in capsys.readouterr().err
    tags["stream-aml/alerts"] = ["a" * 40]
    assert cs.check_images() == 0


# --- cloud-images skips what ECR already holds (immutable tags, the tag is the SHA) ---------------


def test_images_to_build_skips_a_tag_that_is_already_in_ecr() -> None:
    sha = "a" * 40
    images = [{"name": "scorer"}, {"name": "alerts"}, {"name": "mlflow"}]
    tags = {"stream-aml/scorer": [sha, "b" * 40], "stream-aml/alerts": ["b" * 40]}
    build, skip = cs.images_to_build(images, tags, sha)
    assert [i["name"] for i in build] == ["alerts", "mlflow"]
    assert skip == ["scorer"]


SHA = "a" * 40


def _images_env(monkeypatch, tags: dict[str, list[str]], local: dict[str, str | None]):
    """AWS, Docker and git faked. `local` maps image name -> `docker image inspect` output (None =
    no such image). Returns the list of commands run through `_sh`."""
    ran: list[list[str]] = []
    monkeypatch.setattr(cs, "_git_head", lambda: SHA)
    monkeypatch.setattr(cs, "_dirty_tracked", lambda: "")
    monkeypatch.setattr(
        cs,
        "load_images",
        lambda *a: [{"name": "scorer", "dockerfile": "d"}, {"name": "alerts", "dockerfile": "d"}],
    )
    monkeypatch.setattr(
        cs,
        "_tf_outputs",
        lambda: {
            "ecr_repositories": {"scorer": "h/stream-aml/scorer", "alerts": "h/stream-aml/alerts"}
        },
    )
    monkeypatch.setattr(cs, "ecr_tags", lambda repo: tags.get(repo, []))
    monkeypatch.setattr(cs, "_inspect_local", lambda name, sha: local.get(name))
    monkeypatch.setattr(cs, "_sh", lambda cmd, **kw: ran.append(list(cmd)))

    class Done:
        stdout = ""

    monkeypatch.setattr(cs.subprocess, "run", lambda *a, **kw: Done())
    return ran


AMD64_AT_HEAD = f"amd64 {SHA}"


def test_cloud_images_build_builds_amd64_locally_tagged_with_head_and_calls_no_aws(
    monkeypatch, capsys
) -> None:
    ran = _images_env(monkeypatch, {}, {"scorer": AMD64_AT_HEAD, "alerts": None})
    monkeypatch.setattr(cs, "_tf_outputs", lambda: pytest.fail("terraform/AWS was touched"))
    monkeypatch.setattr(cs, "ecr_tags", lambda r: pytest.fail("ECR was touched"))
    assert cs.build_local() == 0
    builds = [c for c in ran if c[:3] == ["docker", "buildx", "build"]]
    assert len(builds) == 1  # scorer is already built at HEAD
    b = builds[0]
    assert b[b.index("--platform") + 1] == "linux/amd64" and "--load" in b and "--push" not in b
    assert b[b.index("-t") + 1] == f"stream-aml-amd64/alerts:{SHA}"
    assert f"GIT_SHA={SHA}" in b
    assert "scorer: aaaaaaaaaaaa is already built here" in capsys.readouterr().out


def test_cloud_images_build_keeps_the_clean_tree_check(monkeypatch, capsys) -> None:
    ran = _images_env(monkeypatch, {}, {})
    monkeypatch.setattr(cs, "_dirty_tracked", lambda: " M ops/cloud_scale.py")
    assert cs.build_local() == 1 and ran == []
    assert "uncommitted changes" in capsys.readouterr().err


def test_cloud_images_only_pushes_what_ecr_lacks_and_builds_nothing(monkeypatch, capsys) -> None:
    ran = _images_env(
        monkeypatch,
        {"stream-aml/scorer": [SHA]},
        {"scorer": None, "alerts": AMD64_AT_HEAD},  # scorer needs no local image: it is in ECR
    )
    assert cs.push_images() == 0
    assert not [c for c in ran if "build" in c or "buildx" in c]
    assert ["docker", "tag", f"stream-aml-amd64/alerts:{SHA}", f"h/stream-aml/alerts:{SHA}"] in ran
    assert ["docker", "push", f"h/stream-aml/alerts:{SHA}"] in ran
    assert not [c for c in ran if c[:2] == ["docker", "push"] and "scorer" in c[2]]
    assert "scorer: aaaaaaaaaaaa is already in ECR" in capsys.readouterr().out


def test_cloud_images_does_nothing_and_does_not_log_in_when_all_are_in_ecr(
    monkeypatch, capsys
) -> None:
    ran = _images_env(monkeypatch, {"stream-aml/scorer": [SHA], "stream-aml/alerts": [SHA]}, {})
    assert cs.push_images() == 0
    assert ran == []
    assert "nothing to push" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("local", "why"),
    [
        (None, "not built"),
        (f"arm64 {SHA}", "architecture arm64, not amd64"),
        (f"amd64 {'b' * 40}", "built from bbbbbbbbbbbb, not aaaaaaaaaaaa"),
        ("", "architecture unknown"),
    ],
)
def test_cloud_images_refuses_to_push_a_missing_stale_or_wrong_arch_image(
    monkeypatch, capsys, local, why
) -> None:
    ran = _images_env(monkeypatch, {}, {"scorer": AMD64_AT_HEAD, "alerts": local})
    assert cs.push_images() == 1
    assert ran == []  # no login, no tag, no push
    err = capsys.readouterr().err
    assert f"alerts: {why}" in err and "make cloud-images-build" in err


def test_cloud_images_push_keeps_the_clean_tree_check(monkeypatch, capsys) -> None:
    ran = _images_env(monkeypatch, {}, {})
    monkeypatch.setattr(cs, "_dirty_tracked", lambda: " M x")
    assert cs.push_images() == 1 and ran == []


def test_the_local_amd64_images_never_share_a_name_with_the_kind_rehearsals() -> None:
    from ops import kind_rehearsal as kr

    assert cs.local_tag("scorer", SHA).startswith("stream-aml-amd64/")
    assert not cs.local_tag("scorer", SHA).startswith("stream-aml/")  # kind builds stream-aml/<n>
    assert kr.cs is cs and "stream-aml/" in (Path(kr.__file__).read_text())


def test_ecr_tags_reads_a_missing_repository_as_empty_but_not_other_failures(monkeypatch) -> None:
    def fail(stderr: str):
        def f(*args: str):
            raise cs.subprocess.CalledProcessError(254, "aws", stderr=stderr)

        return f

    monkeypatch.setattr(cs, "_aws", fail("An error occurred (RepositoryNotFoundException) ..."))
    assert cs.ecr_tags("stream-aml/x") == []
    monkeypatch.setattr(cs, "_aws", fail("An error occurred (AccessDeniedException) ..."))
    with pytest.raises(cs.subprocess.CalledProcessError):
        cs.ecr_tags("stream-aml/x")


def test_admin_mismatch_compares_the_role_not_the_path_or_the_session() -> None:
    admin = "arn:aws:iam::111122223333:role/managed/AccountFullAccessRole"
    me = "arn:aws:sts::111122223333:assumed-role/AccountFullAccessRole/shekar"
    assert cs.admin_mismatch(me, admin) is None
    assert "another account" in cs.admin_mismatch(me.replace("1111", "9999"), admin)
    assert "OtherRole" in cs.admin_mismatch(me.replace("AccountFullAccessRole", "OtherRole"), admin)
    assert (
        cs.admin_mismatch("arn:aws:iam::111122223333:user/me", "arn:aws:iam::111122223333:user/me")
        is None
    )
    assert "form" in cs.admin_mismatch("garbage", admin)


def test_guard_admin_lets_the_probe_through_and_stops_a_node_profile_on_a_mismatch(
    monkeypatch, tmp_path, capsys
) -> None:
    assert cs.guard_admin("none") == 0
    (tmp_path / "terraform.tfvars").write_text(
        'admin_principal_arn = "arn:aws:iam::111122223333:role/managed/Admin"\n'
    )
    monkeypatch.setattr(cs, "TF_SCALE", tmp_path)
    monkeypatch.setattr(
        cs, "_aws", lambda *a: {"Arn": "arn:aws:sts::111122223333:assumed-role/Admin/s"}
    )
    assert cs.guard_admin("min12") == 0
    monkeypatch.setattr(
        cs, "_aws", lambda *a: {"Arn": "arn:aws:sts::111122223333:assumed-role/Dev/s"}
    )
    assert cs.guard_admin("min12") == 1 and "NOT APPLYING" in capsys.readouterr().err


# --- a replay in which Kafka deleted records is INVALID (D84) ------------------------------------


def _offsets(text_by_topic: dict[str, str]):
    def run(cmd, **kw):
        topic = cmd[cmd.index("--topic") + 1]
        time_arg = cmd[cmd.index("--time") + 1]
        key = f"{topic}|{time_arg}"

        class Done:
            stdout = text_by_topic.get(key, "".join(f"{topic}:{p}:0\n" for p in range(2)))

        return Done()

    return run


def test_parse_offsets_reads_one_offset_per_partition() -> None:
    assert cs.parse_offsets("tx.scores:0:5\ntx.scores:1:0\nWARN noise\n") == {0: 5, 1: 0}


def test_a_start_offset_above_zero_names_the_topic_and_makes_the_run_invalid() -> None:
    start = {"tx.features": {0: 0, 1: 4337}, "tx.scores": {0: 0, 1: 0}}
    assert cs.deleted_topics(start) == {"tx.features": {1: 4337}}
    doc = cs.replay_offsets_doc("r1", "q16", start, start, job_completed=True)
    assert doc["status"] == "INVALID"
    assert doc["topics_with_deleted_records"] == {"tx.features": {"1": 4337}}
    ok = cs.replay_offsets_doc(
        "r1", "q16", {"tx.scores": {0: 0}}, {"tx.scores": {0: 9}}, job_completed=True
    )
    assert ok["status"] == "VALID" and ok["topics_with_deleted_records"] == {}
    # a Job that did not finish is not a valid run either
    assert cs.replay_offsets_doc("r1", "q16", {}, {}, job_completed=False)["status"] == "INVALID"


def test_the_replay_record_is_written_and_a_deletion_fails_the_run(
    monkeypatch, tmp_path, capsys
) -> None:
    monkeypatch.setattr(cs, "ROOT", tmp_path)
    monkeypatch.setattr(cs, "_provenance", lambda: {"git_sha": "x"})
    deleted = _offsets({"tx.canonical|-2": "tx.canonical:0:0\ntx.canonical:1:12\n"})
    assert cs.record_replay_offsets("r9", "min12", Path("/k"), job_completed=True, run=deleted) == 1
    doc = json.loads((tmp_path / "results" / "M09" / "eks_replay_r9.json").read_text())
    assert doc["status"] == "INVALID" and doc["topics_with_deleted_records"] == {
        "tx.canonical": {"1": 12}
    }
    assert "INVALID RUN" in capsys.readouterr().err
    assert (
        cs.record_replay_offsets("r10", "min12", Path("/k"), job_completed=True, run=_offsets({}))
        == 0
    )
    assert (
        json.loads((tmp_path / "results" / "M09" / "eks_replay_r10.json").read_text())["status"]
        == "VALID"
    )
    assert "VALID" in capsys.readouterr().out


def test_replay_waits_for_the_job_then_records_offsets(monkeypatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(
        cs, "_tf_outputs",
        lambda: {"node_profile": "min12", "cluster_name": "c", "ecr_repositories": {"a": "h/a"}},
    )  # fmt: skip
    monkeypatch.setattr(cs, "load_releases", lambda **k: [{"name": "replayer"}])
    monkeypatch.setattr(cs, "_kubeconfig", lambda c: Path("/k"))
    monkeypatch.setattr(cs, "_git_head", lambda: "a" * 40)
    monkeypatch.setattr(cs, "install_releases", lambda *a, **k: calls.append("install"))

    class Waited:
        returncode = 0
        stderr = ""

    monkeypatch.setattr(cs.subprocess, "run", lambda cmd, **k: calls.append(cmd[3]) or Waited())
    # (the apps wait runs first: `kubectl --kubeconfig <k> wait`, then the Job's wait)
    monkeypatch.setattr(
        cs, "record_replay_offsets",
        lambda run_id, profile, kc, job_completed, run=None: (
            calls.append(f"record:{job_completed}") or 1
        ),
    )  # fmt: skip
    assert cs.replay() == 1  # the verdict of the record is the verdict of the run
    assert calls == ["wait", "install", "wait", "record:True"]


# --- cloud-down destroys with the profile it was given, as cloud-up applies ------------------


def _make_n(target: str, *args: str) -> str:
    done = cs.subprocess.run(
        ["make", "-n", target, "TF_STATE_BUCKET=b", *args],
        cwd=cs.ROOT, capture_output=True, text=True, check=True,
    )  # fmt: skip
    return done.stdout


def test_cloud_down_passes_the_node_profile_to_destroy_like_cloud_up_does_to_apply() -> None:
    def line(out: str, verb: str) -> str:
        (hit,) = [x for x in out.splitlines() if "terraform -chdir=" in x and f" {verb}" in x]
        return hit

    for args, want in (([], "min12"), (["PROFILE=none"], "none"), (["NODE_PROFILE=q16"], "q16")):
        assert line(_make_n("cloud-down", *args), "destroy").endswith(
            f"destroy -var node_profile={want}"
        )
        assert line(_make_n("cloud-up", *args), "apply").endswith(f"apply -var node_profile={want}")


def test_guard_down_refuses_a_profile_that_is_not_the_applied_one(monkeypatch, capsys) -> None:
    monkeypatch.setattr(cs, "_tf_outputs", lambda: {"node_profile": "none"})
    assert cs.guard_down("min12") == 1
    assert "PROFILE=none" in capsys.readouterr().err
    assert cs.guard_down("none") == 0


# --- the `none` profile: the EKS probe ----------------------------------------------------------


def test_none_costs_only_the_control_plane() -> None:
    c = cs.cost_per_hour("none", node_disk_gb=20, kafka_pvc_gb=100, pvcs=0)
    assert c["total"] == c["eks_control_plane"] == Decimal("0.1000")
    assert c["nodes"] == c["ebs"] == c["public_ipv4"] == 0


def test_none_banner_says_no_nodes_and_shows_the_hourly_cost() -> None:
    text = "\n".join(cs.banner_lines("up", "none"))
    assert "0 nodes, 0 vCPUs" in text and "$0.1000/hour" in text and "no nodes" in text


def test_uninstall_for_none_skips_helm_but_still_checks_volumes_through_aws(
    monkeypatch, capsys
) -> None:
    monkeypatch.setattr(cs, "_tf_outputs", lambda: {"node_profile": "none", "cluster_name": "c"})
    monkeypatch.setattr(cs, "_kubeconfig", lambda c: pytest.fail("no kubeconfig for none"))
    asked = []
    monkeypatch.setattr(cs, "_aws", lambda *a, **k: asked.append(a) or {"Volumes": []})
    assert cs.uninstall() == 0
    assert asked and "describe-volumes" in asked[0]  # the profile output is not proof of no volumes
    assert "AWS only" in capsys.readouterr().out
    # a volume of ours left behind makes it stop, whatever the profile output said
    mine = {
        "VolumeId": "vol-1",
        "State": "available",
        "Tags": [{"Key": "project", "Value": "stream-aml"}],
    }
    monkeypatch.setattr(cs, "_aws", lambda *a, **k: {"Volumes": [mine]})
    assert cs.wait_volumes(timeout_s=-1, poll_s=0, kubectl=False) == 1


def test_uninstall_with_an_empty_state_still_checks_volumes(monkeypatch) -> None:
    monkeypatch.setattr(cs, "_tf_outputs", lambda: {})  # `terraform output` on an empty state
    monkeypatch.setattr(cs, "_aws", lambda *a, **k: {"Volumes": []})
    assert cs.uninstall() == 0


def test_uninstall_stops_when_the_state_cannot_be_read(monkeypatch, capsys) -> None:
    """An unreadable state is not "no cluster": Helm would be skipped on a live cluster."""

    def unreadable() -> dict:
        raise cs.subprocess.CalledProcessError(1, "terraform")

    monkeypatch.setattr(cs, "_tf_outputs", unreadable)
    monkeypatch.setattr(cs, "_aws", lambda *a, **k: pytest.fail("no AWS call may follow"))
    assert cs.uninstall() == 1
    assert "cannot be read" in capsys.readouterr().err


def test_another_projects_csi_volume_does_not_block_our_teardown() -> None:
    ours_tag = {
        "VolumeId": "vol-a",
        "State": "in-use",
        "Tags": [{"Key": "project", "Value": "stream-aml"}],
    }
    ours_pvc = {
        "VolumeId": "vol-b",
        "State": "available",
        "Tags": [{"Key": "kubernetes.io/created-for/pvc/namespace", "Value": "kafka"}],
    }
    theirs = {
        "VolumeId": "vol-c",
        "State": "in-use",
        "Tags": [{"Key": "kubernetes.io/created-for/pvc/namespace", "Value": "edgar"}],
    }
    answer = {"Volumes": [ours_tag, ours_pvc, theirs]}
    assert cs.volumes_left(answer) == ["vol-a (in-use)", "vol-b (available)"]
    assert cs.volumes_unattributed(answer) == ["vol-c (in-use)"]


def test_cloud_up_refuses_to_change_the_profile_of_an_existing_cluster(monkeypatch, capsys) -> None:
    monkeypatch.setattr(cs, "_tf_outputs", lambda: {"node_profile": "q16"})
    assert cs.guard_up("none") == 1 and "make cloud-down" in capsys.readouterr().err
    assert cs.guard_up("q16") == 0

    def no_state() -> dict:
        raise OSError

    monkeypatch.setattr(cs, "_tf_outputs", no_state)
    assert cs.guard_up("none") == 0


def test_an_unreachable_cluster_api_stops_the_teardown(monkeypatch, capsys) -> None:
    import subprocess as sp

    monkeypatch.setattr(cs, "_tf_outputs", lambda: {"node_profile": "min12", "cluster_name": "c"})
    monkeypatch.setattr(cs, "_kubeconfig", lambda c: None)

    def refuse(*a, **k):
        raise sp.CalledProcessError(1, "kubectl", stderr=b"i/o timeout")

    monkeypatch.setattr(cs.subprocess, "run", refuse)
    assert cs.uninstall() == 1
    assert "does not answer" in capsys.readouterr().err


def test_state_profile_reads_what_was_applied_and_falls_back_without_state(monkeypatch) -> None:
    monkeypatch.setattr(cs, "_tf_outputs", lambda: {"node_profile": "q16"})
    assert cs.state_profile("min12") == "q16"

    def boom() -> dict:
        raise OSError("no terraform")

    monkeypatch.setattr(cs, "_tf_outputs", boom)
    assert cs.state_profile("min12") == "min12"


def test_the_default_profile_is_min12() -> None:
    assert cs.DEFAULT_PROFILE == "min12"


# --- kind rehearsal (pure parts) ------------------------------------------------------------------


def test_the_kind_guard_accepts_only_one_local_cluster() -> None:
    from ops import kind_rehearsal as kr

    def cfg(server: str, ctx: str = "kind-stream-aml", extra: bool = False) -> str:
        clusters = [{"name": "a", "cluster": {"server": server}}]
        contexts = [{"name": ctx}]
        if extra:
            clusters.append({"name": "b", "cluster": {"server": "https://x.eks.amazonaws.com"}})
        import yaml

        return yaml.safe_dump({"clusters": clusters, "contexts": contexts})

    assert kr.server_is_local(cfg("https://127.0.0.1:41234"))
    assert not kr.server_is_local(cfg("https://ABCD.gr7.us-east-2.eks.amazonaws.com"))
    assert not kr.server_is_local(cfg("https://127.0.0.1:1", ctx="stream-aml-scale"))
    assert not kr.server_is_local(cfg("https://127.0.0.1:1", extra=True))


def test_kind_mounts_the_warehouse_read_only_at_the_same_path(tmp_path) -> None:
    from ops import kind_rehearsal as kr

    mount = kr.kind_config(tmp_path)["nodes"][0]["extraMounts"][0]
    assert mount == {"hostPath": str(tmp_path), "containerPath": str(tmp_path), "readOnly": True}
    other = kr.kind_config(tmp_path, Path("/Volumes/ssd/warehouse"))["nodes"][0]["extraMounts"][0]
    assert other["hostPath"] == str(tmp_path) and other["containerPath"] == "/Volumes/ssd/warehouse"


def test_offsets_are_summed_over_partitions_and_the_reference_is_read() -> None:
    from ops import kind_rehearsal as kr

    assert kr.sum_offsets("tx.scores:0:10\ntx.scores:1:5\nnoise\n") == 15
    ref = {
        "pipeline": {
            "after_1": {"alerts": 19, "cases": 18, "case_jobs": 18, "audit_log": 19},
            "drain_1": {"canonical": 120000, "scores": 119017},
        }
    }
    exp = kr.expected_counts(ref)
    assert exp["alerts"] == 19 and exp["scores"] == 119017
    cmp = kr.compare(exp, {**exp, "alerts": 20})
    assert not cmp["all_equal"] and cmp["rows"]["alerts"]["equal"] is False
    assert kr.compare(exp, dict(exp))["all_equal"]
    assert (
        kr.compare(exp, {"canonical": None})["all_equal"] is False
    )  # a missing number never matches


def test_the_replay_overrides_name_the_local_catalog_and_the_exact_slice(tmp_path) -> None:
    from ops import kind_rehearsal as kr

    sets = kr.replay_sets(warehouse=tmp_path, pg_password="pw")
    assert "combined=true" in sets and "maxMessages=120000" in sets and "from=2022-09-05" in sets
    assert f"warehouse=file://{tmp_path}" in sets
    assert any(s.startswith("icebergUri=") and "host.docker.internal" in s for s in sets)


# --- Session A runs deploy -> model-publish -> replay, in the order the kind rehearsal used ---


def test_session_a_and_the_kind_rehearsal_install_the_same_releases_in_the_same_order() -> None:
    kind_only_skips = {
        "storage"
    }  # skip_profiles: [kind]: no EBS (monitoring runs on kind too, M14)
    for stage in ("deploy", "replay"):
        eks = [r["name"] for r in cs.load_releases(profile="min12", stage=stage)]
        kind = [r["name"] for r in cs.load_releases(profile="kind", stage=stage)]
        assert [n for n in eks if n not in kind_only_skips] == kind
    assert [r["name"] for r in cs.load_releases(profile="min12", stage="replay")] == ["replayer"]


def test_no_helm_wait_can_depend_on_the_model_being_published() -> None:
    """The scorer Pod cannot start until `cloud-model-publish` has made its attestation
    ConfigMap, so the release that holds it must not use `helm --wait`, and nothing installed
    after it may wait on a Deployment that needs the scorer."""
    releases = cs.load_releases(profile="min12", stage="deploy")
    by_name = {r["name"]: r for r in releases}
    assert by_name["apps"].get("wait", True) is False  # the scorer lives in `apps`
    args = cs.helm_install_args(
        by_name["apps"], sha="a" * 40, registry="h", kubeconfig=Path("/k"), profile="min12",
        outputs={"bucket": "b"}, run_id="r1",
    )  # fmt: skip
    assert "--wait" not in args
    names = [r["name"] for r in releases]
    assert names.index("mlflow") < names.index("apps")  # publish needs MLflow, not the scorer
    assert names[-1] == "apps"  # nothing is installed after it that could wait for the scorer
    for r in releases[: names.index("apps")]:
        assert "scorer" not in json.dumps(r)
    assert cs.load_releases(profile="min12", stage="replay")[0].get("wait", True) is False


def test_the_make_targets_run_deploy_then_model_publish_then_replay_like_kind() -> None:
    text = (Path(__file__).resolve().parents[2] / "ops" / "kind_rehearsal.py").read_text()
    order = [text.index(f"step_{s}(") for s in ("deploy", "publish", "replay", "report")]
    assert order == sorted(order)  # main() runs them in this order for `all`
    runbook = (Path(__file__).resolve().parents[2] / "docs" / "runbook_session_a.md").read_text()
    steps = [
        "make cloud-images-build",
        "make cloud-preflight",
        "make cloud-up",
        "make cloud-images",
        "make cloud-deploy",
        "make cloud-model-publish",
        "make cloud-replay",
        "make cloud-report",
        "make cloud-down",
        "make teardown-check",
    ]
    runbook = runbook[runbook.index("## 1. The steps") :]
    where = [re.search(re.escape(s) + r"(?![-\w])", runbook).start() for s in steps]
    assert where == sorted(where), "the runbook lists the commands out of order"


def _apps_run(returncode: int, stderr: str = ""):
    calls: list[list[str]] = []

    def run(cmd, **kw):
        calls.append(list(cmd))
        return type("P", (), {"returncode": returncode, "stderr": stderr, "stdout": ""})()

    return run, calls


def test_wait_apps_ready_waits_for_every_deployment_in_aml() -> None:
    run, calls = _apps_run(0)
    assert cs.wait_apps_ready(Path("/k"), run) == 0
    cmd = calls[0]
    assert cmd[:2] == ["kubectl", "--kubeconfig"] and "--for=condition=available" in cmd
    assert "--all" in cmd and cmd[cmd.index("--namespace") + 1] == "aml"


def test_replay_does_not_start_when_the_scorer_is_not_available(monkeypatch, capsys) -> None:
    run, _ = _apps_run(1, "timed out waiting for the condition on deployments/scorer")
    monkeypatch.setattr(cs.subprocess, "run", run)
    assert cs.wait_apps_ready(Path("/k")) == 1
    err = capsys.readouterr().err
    assert "NOT STARTING THE REPLAY" in err and "make cloud-model-publish" in err
    monkeypatch.setattr(
        cs, "_tf_outputs",
        lambda: {"node_profile": "min12", "cluster_name": "c", "ecr_repositories": {"a": "h/a"}},
    )  # fmt: skip
    monkeypatch.setattr(cs, "load_releases", lambda **k: [{"name": "replayer"}])
    monkeypatch.setattr(cs, "_kubeconfig", lambda c: Path("/k"))
    monkeypatch.setattr(
        cs, "install_releases", lambda *a, **k: pytest.fail("the replayer was installed")
    )
    assert cs.replay() == 1


def test_the_sagemaker_stack_is_known_and_its_bucket_is_recognised_without_a_tag() -> None:
    assert "sagemaker" in cs.STACKS
    assert cs.stack_of("stream-aml-sagemaker-111122223333", {}) == "sagemaker"
    left = [(cs.Leftover("s3", "stream-aml-sagemaker-111122223333", stack="sagemaker"), "session")]
    clean, _, kept = cs.verdict(left, stack="scale")
    assert clean and [k.stack for k in kept] == ["sagemaker"]  # kept, not a scale leftover
    clean, _, _ = cs.verdict(left, stack="sagemaker")
    assert not clean  # judged under its own stack, the bucket is a leftover
