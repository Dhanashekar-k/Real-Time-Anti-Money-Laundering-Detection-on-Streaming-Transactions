"""Every Terraform root tags what it makes with `stack=<root>` (the scale root's launch template and
EBS CSI tags too), because `make teardown-check` judges stack=scale only and lists the other stacks
as kept. A root that lost its tag would make its own resources "unattributed" and so a leftover."""

import re
from pathlib import Path

import pytest

TF = Path(__file__).resolve().parents[2] / "infra" / "terraform"
ROOTS = {"scale": TF / "envs" / "scale", "glue": TF / "glue", "bootstrap": TF / "bootstrap"}

pytestmark = pytest.mark.unit


def _default_tags(root: Path) -> dict[str, str]:
    """key -> value as written: a quoted literal keeps its quotes, a variable reads var.x."""
    text = (root / "providers.tf").read_text()
    block = re.search(r"default_tags\s*\{\s*tags\s*=\s*\{(.*?)\n\s*\}\s*\n\s*\}", text, re.S)
    assert block, f"{root}: no default_tags block"
    return dict(re.findall(r'^\s*(\w+)\s*=\s*("[^"]*"|var\.\w+)', block.group(1), re.M))


@pytest.mark.parametrize("stack", sorted(ROOTS))
def test_each_root_tags_its_resources_with_its_own_stack(stack: str) -> None:
    tags = _default_tags(ROOTS[stack])
    assert tags["stack"] == f'"{stack}"'
    assert tags["project"] == '"stream-aml"'


def test_the_scale_root_tags_launch_template_and_csi_volumes_like_the_provider() -> None:
    """default_tags miss instances, node and CSI volumes; local.tags covers them."""
    text = (ROOTS["scale"] / "profiles.tf").read_text()
    start = text.index("  tags = {", text.index("PVC volumes)"))
    block = text[start : text.index("\n  }", start)]
    local = dict(re.findall(r'^\s*(\w+)\s*=\s*("[^"]*"|var\.\w+)', block, re.M))
    provider = _default_tags(ROOTS["scale"])
    assert set(local) == set(provider) == {"project", "owner", "ttl", "stack"}
    assert local["stack"] == '"scale"' and local["ttl"] == '"session"'


def test_the_scale_destroy_leaves_nothing_the_check_would_judge_as_another_stack() -> None:
    """The check's own lookups (VPC, addresses) filter on stack=scale."""
    src = (Path(__file__).resolve().parents[2] / "ops" / "cloud_scale.py").read_text()
    assert src.count("Name=tag:stack,Values=scale") == 2
