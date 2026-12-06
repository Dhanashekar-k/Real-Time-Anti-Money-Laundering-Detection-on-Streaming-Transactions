"""The EKS scale stage (M09 Part B): infra/terraform/envs/scale checked as text, and against
ops.cloud_scale. Nothing here calls AWS or runs Terraform plan/apply; `terraform validate` is run by
hand (see the README). These are text checks, not a Terraform parser: they catch the usual ways to
break rule 5 or rule 10, they do not prove the config applies."""

import re
from pathlib import Path

import pytest

from ops import cloud_scale

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
SCALE = ROOT / "infra" / "terraform" / "envs" / "scale"
ALLOWED_TYPES = {"m7i-flex.large", "c7i-flex.large"}
EXPECTED_FILES = [
    "versions.tf",
    "providers.tf",
    "variables.tf",
    "profiles.tf",
    "vpc.tf",
    "eks.tf",
    "nodegroups.tf",
    "iam.tf",
    "s3.tf",
    "ecr.tf",
    "outputs.tf",
    "terraform.tfvars.example",
    "README.md",
]


def _read(name: str) -> str:
    return (SCALE / name).read_text()


def _tf() -> str:
    return "\n".join(p.read_text() for p in sorted(SCALE.glob("*.tf")))


def _code(text: str) -> str:
    """The text without whole-line comments (a comment may explain the rule it obeys)."""
    return "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith(("#", "//")))


def _blocks(text: str, header: str) -> list[str]:
    """Bodies of every `header { ... }` block, found by brace matching."""
    out = []
    for m in re.finditer(header + r"\s*\{", text):
        depth, i = 1, m.end()
        while i < len(text) and depth:
            depth += {"{": 1, "}": -1}.get(text[i], 0)
            i += 1
        out.append(text[m.end() : i - 1])
    return out


def parse_profiles(text: str) -> dict[str, dict[str, tuple[int, str]]]:
    """`local.profiles` of profiles.tf -> {profile: {group: (count, instance_type)}}."""
    (body,) = _blocks(text, r"\bprofiles\s*=")
    out: dict[str, dict[str, tuple[int, str]]] = {}
    for name in re.findall(r"^\s*(\w+)\s*=\s*\{\}\s*$", body, re.M):  # `none = {}`
        out[name] = {}
    for name, inner in re.findall(r"(\w+)\s*=\s*\{(\s*\n.*?)\n    \}", body, re.S):
        groups = re.findall(
            r'(\w+)\s*=\s*\{\s*count\s*=\s*(\d+),\s*instance_type\s*=\s*"([^"]+)"\s*\}', inner
        )
        out[name] = {g: (int(n), t) for g, n, t in groups}
    return out


# --- layout -----------------------------------------------------------------------------------


@pytest.mark.parametrize("name", EXPECTED_FILES)
def test_the_root_has_its_files(name: str) -> None:
    assert (SCALE / name).is_file()


def test_the_example_tfvars_has_a_placeholder_account_and_no_real_one() -> None:
    text = _read("terraform.tfvars.example")
    assert 'expected_account_id = "123456789012"' in text


def test_no_account_id_is_hard_coded_in_the_root() -> None:
    for p in sorted(SCALE.glob("*.tf")) + [SCALE / "README.md"]:
        found = set(re.findall(r"(?<![0-9])[0-9]{12}(?![0-9])", _code(p.read_text())))
        assert not found, f"{p.name}: a 12-digit number (an account id?): {found}"


# --- providers, backend -----------------------------------------------------------------------


def test_provider_tags_and_account_guard() -> None:
    text = _read("providers.tf")
    assert 'project = "stream-aml"' in text
    assert 'ttl     = "session"' in text
    assert "owner   = var.owner" in text
    assert "allowed_account_ids = [var.expected_account_id]" in text
    assert "region  = var.region" in text


def test_backend_is_a_partial_s3_backend_with_lockfile_and_its_own_key() -> None:
    text = _read("versions.tf")
    assert 'key          = "scale/terraform.tfstate"' in text
    assert re.search(r"use_lockfile\s*=\s*true", text)
    assert "dynamodb_table" not in text
    assert not re.search(r"^\s*bucket\s*=", text, re.MULTILINE)  # passed at init (account id)
    assert 'required_version = ">= 1.11"' in text
    assert 'version = "~> 6.73"' in text


def test_account_id_variable_is_validated_and_has_no_default() -> None:
    text = _read("variables.tf")
    (body,) = _blocks(text, r'variable "expected_account_id"')
    assert "default" not in body
    assert "[0-9]{12}" in body


# --- node profiles and instance types (D24, rule 10) ------------------------------------------


def test_profiles_equal_the_python_table_exactly() -> None:
    assert parse_profiles(_read("profiles.tf")) == cloud_scale.NODE_PROFILES


def test_the_python_table_has_the_numbers_the_manual_and_d24_state() -> None:
    nodes = {p: sum(n for n, _ in g.values()) for p, g in cloud_scale.NODE_PROFILES.items()}
    assert nodes == {"none": 0, "q16": 8, "min12": 6, "full24": 12}
    assert {p: cloud_scale.profile_vcpus(p) for p in nodes} == {
        "none": 0,
        "q16": 16,
        "min12": 12,
        "full24": 24,
    }


def test_only_the_two_allowed_instance_types_appear_anywhere() -> None:
    code = _code(_tf())
    types = set(re.findall(r'"([a-z]\d[a-z0-9]*(?:-flex)?\.[a-z0-9]+)"', code))
    assert types == ALLOWED_TYPES
    assert not re.search(r"\b(t3|t4g|t3a|m5|m6i|c5|c6i|r5|m7i|c7i)\.", code)  # non-flex or other


def test_every_node_group_checks_the_allowed_types_and_the_vcpu_quota_at_plan_time() -> None:
    text = _read("nodegroups.tf")
    assert "contains(local.allowed_instance_types, each.value.instance_type)" in text
    assert "local.node_vcpus <= var.vcpu_quota" in text
    assert "precondition" in text
    assert re.search(
        r"allowed_instance_types\s*=\s*\[\"m7i-flex.large\", \"c7i-flex.large\"\]",
        _read("profiles.tf"),
    )
    (body,) = _blocks(_read("variables.tf"), r'variable "vcpu_quota"')
    assert re.search(r"default\s*=\s*16\b", body)


def test_default_profile_is_min12_and_only_known_profiles_validate() -> None:
    (body,) = _blocks(_read("variables.tf"), r'variable "node_profile"')
    assert re.search(r'default\s*=\s*"min12"', body)
    assert '["none", "min12", "q16", "full24"]' in body
    assert cloud_scale.DEFAULT_PROFILE == "min12"


def test_the_none_profile_has_no_nodes_and_no_addon_that_needs_one() -> None:
    assert cloud_scale.NODE_PROFILES["none"] == {}
    assert cloud_scale.profile_vcpus("none") == 0
    eks = _code(_read("eks.tf"))
    for addon in ("vpc_cni", "kube_proxy", "pod_identity_agent", "coredns", "ebs_csi"):
        (body,) = _blocks(eks, rf'resource "aws_eks_addon" "{addon}"')
        assert "count = local.has_nodes ? 1 : 0" in body
    assert re.search(r"has_nodes\s*=\s*local\.node_count > 0", _code(_read("profiles.tf")))
    # sum([]) is an error in Terraform: the probe's plan failed on it (D84)
    assert "sum(concat([0], [for g in local.node_groups" in _code(_read("profiles.tf"))


def test_the_node_groups_are_fixed_size_on_demand_al2023_with_labels_and_taints() -> None:
    text = _code(_read("nodegroups.tf"))
    assert re.search(r"desired_size\s*=\s*each\.value\.count", text)
    assert re.search(r"min_size\s*=\s*each\.value\.count", text)
    assert re.search(r"max_size\s*=\s*each\.value\.count", text)
    assert 'ami_type       = "AL2023_x86_64_STANDARD"' in text
    assert not re.search(r'"AL2_', text)
    assert re.search(r"group\s*=\s*each\.key", text)
    assert re.search(r"max_unavailable\s*=\s*1\b", text)
    assert "for_each = local.node_groups" in text
    assert "autoscal" not in _code(_tf()).lower()


def test_taints_are_dedicated_kafka_and_flink_noschedule() -> None:
    prof = _code(_read("profiles.tf"))
    assert 'kafka  = [{ key = "dedicated", value = "kafka", effect = "NO_SCHEDULE" }]' in prof
    assert 'flink  = [{ key = "dedicated", value = "flink", effect = "NO_SCHEDULE" }]' in prof
    assert "system = []" in prof and "apps   = []" in prof
    assert 'dynamic "taint"' in _read("nodegroups.tf")


def test_capacity_is_on_demand_unless_the_spot_variable_is_set() -> None:
    (body,) = _blocks(_read("variables.tf"), r'variable "spot_for_flink_and_apps"')
    assert re.search(r"default\s*=\s*false\b", body)
    prof = _code(_read("profiles.tf"))
    assert 'system = "ON_DEMAND"' in prof and 'kafka  = "ON_DEMAND"' in prof
    assert prof.count('var.spot_for_flink_and_apps ? "SPOT" : "ON_DEMAND"') == 2
    assert "capacity_type  = local.capacity_type[each.key]" in _code(_read("nodegroups.tf"))


def test_root_volume_is_encrypted_gp3_20_gib_and_instances_are_tagged() -> None:
    nodes = _read("nodegroups.tf")
    assert 'volume_type           = "gp3"' in nodes
    assert re.search(r"encrypted\s*=\s*true", nodes)
    assert 'http_tokens   = "required"' in nodes
    for resource_type in ("instance", "volume"):
        assert f'resource_type = "{resource_type}"' in nodes
    (body,) = _blocks(_read("variables.tf"), r'variable "node_volume_gib"')
    assert re.search(r"default\s*=\s*20\b", body)
    assert re.search(
        r'tags = \{\s*project = "stream-aml"\s*owner\s*=\s*var\.owner\s*ttl\s*=\s*"session"',
        _read("profiles.tf"),
    )


# --- cost and safety rules (rule 5) -----------------------------------------------------------


def test_no_nat_no_load_balancer_no_security_group_rules() -> None:
    code = _code(_tf())
    assert not re.search(r'resource\s+"aws_nat_gateway"', code)
    assert not re.search(r'resource\s+"aws_(?:lb|alb|elb|eip)', code)
    assert not re.search(r"LoadBalancer", code)
    # This root creates no security groups, hence no 0.0.0.0/0 (or any) ingress rule.
    assert not re.search(r'resource\s+"aws_(?:default_)?security_group', code)
    assert not re.search(r"aws_vpc_security_group_(?:ingress|egress)_rule", code)
    assert not re.search(r"^\s*ingress\s*\{", code, re.MULTILINE)


def test_the_only_open_cidr_is_the_default_route_and_the_guarded_api_endpoint_variable() -> None:
    hits = [
        (p.name, ln.strip())
        for p in sorted(SCALE.glob("*.tf"))
        for ln in _code(p.read_text()).splitlines()
        if "0.0.0.0/0" in ln
    ]
    assert sorted({name for name, _ in hits}) == ["variables.tf", "vpc.tf"]
    assert ("vpc.tf", 'cidr_block = "0.0.0.0/0"') in hits
    # In variables.tf it appears only in the refusal (condition and message), never as a default.
    assert not any(re.match(r"default\s*=", ln) for name, ln in hits if name == "variables.tf")
    assert re.search(
        r'route\s*\{\s*cidr_block = "0.0.0.0/0"\s*gateway_id = aws_internet_gateway',
        _read("vpc.tf"),
    )


def test_the_api_endpoint_has_no_default_and_refuses_the_open_cidr_unless_allowed() -> None:
    text = _read("variables.tf")
    (body,) = _blocks(text, r'variable "endpoint_public_access_cidrs"')
    assert not re.search(r"^\s*default\s*=", body, re.MULTILINE)
    assert 'var.allow_open_api || !contains(var.endpoint_public_access_cidrs, "0.0.0.0/0")' in body
    (allow,) = _blocks(text, r'variable "allow_open_api"')
    assert re.search(r"default\s*=\s*false\b", allow) and "bool" in allow
    assert "public_access_cidrs     = var.endpoint_public_access_cidrs" in _code(_read("eks.tf"))


def test_the_example_tfvars_sets_the_api_cidr_to_a_documentation_address_and_no_open_cidr() -> None:
    text = _code(_read("terraform.tfvars.example"))
    assert 'endpoint_public_access_cidrs = ["203.0.113.7/32"]' in text
    assert "0.0.0.0/0" not in text
    assert "allow_open_api" not in text
    assert re.search(r'^admin_principal_arn = "arn:aws:iam::123456789012:role/', text, re.M)


def test_vpc_is_two_public_subnets_with_an_s3_gateway_endpoint() -> None:
    vpc = _code(_read("vpc.tf"))
    assert "slice(data.aws_availability_zones.available.names, 0, 2)" in vpc
    assert 'vpc_endpoint_type = "Gateway"' in vpc
    assert 'service_name      = "com.amazonaws.${var.region}.s3"' in vpc
    assert "route_table_ids   = [aws_route_table.public.id]" in vpc
    assert "map_public_ip_on_launch = true" in vpc
    assert "aws_subnet" in vpc and "private" not in vpc


def test_cluster_has_logging_off_api_auth_standard_support_and_a_kubectl_entry() -> None:
    eks = _code(_read("eks.tf"))
    assert "enabled_cluster_log_types = []" in eks
    assert 'authentication_mode                         = "API"' in eks
    assert "bootstrap_cluster_creator_admin_permissions = false" in eks
    assert 'support_type = "STANDARD"' in eks
    assert "AmazonEKSClusterAdminPolicy" in eks
    assert re.search(r'access_scope \{\s*type = "cluster"', eks)
    (body,) = _blocks(_read("variables.tf"), r'variable "kubernetes_version"')
    assert re.search(r'default\s*=\s*"1\.36"', body)


def test_addons_are_the_five_named_ones_and_ebs_csi_tags_its_volumes() -> None:
    eks = _code(_read("eks.tf"))
    names = re.findall(r'addon_name\s*=\s*"([^"]+)"', eks)
    assert sorted(names) == sorted(
        ["vpc-cni", "coredns", "kube-proxy", "aws-ebs-csi-driver", "eks-pod-identity-agent"]
    )
    (ebs,) = _blocks(eks, r'resource "aws_eks_addon" "ebs_csi"')
    assert "extraVolumeTags = local.tags" in ebs
    assert "pod_identity_association" in ebs
    assert "tolerateAllTaints = true" in ebs


def test_ecr_repositories_force_delete_immutable_and_keep_ten() -> None:
    ecr = _code(_read("ecr.tf"))
    repos = (
        '["replayer", "connector", "flink-features", "scorer", "alerts", "mlflow", '
        '"agent", "api", "drift", "ui"]'
    )
    assert repos in ecr
    assert 'name = "stream-aml/${each.key}"' in ecr
    assert re.search(r"force_delete\s*=\s*true", ecr)
    assert 'image_tag_mutability = "IMMUTABLE"' in ecr
    assert re.search(r"scan_on_push\s*=\s*false", ecr)
    assert "imageCountMoreThan" in ecr and "var.image_retention_count" in ecr
    (body,) = _blocks(_read("variables.tf"), r'variable "image_retention_count"')
    assert re.search(r"default\s*=\s*10\b", body)


# --- the bucket -------------------------------------------------------------------------------


def test_scale_bucket_is_private_encrypted_unversioned_and_destroyable() -> None:
    s3 = _code(_read("s3.tf"))
    assert "bucket = local.scale_bucket" in s3
    assert 'scale_bucket        = "stream-aml-scale-${local.account_id}"' in _read("profiles.tf")
    assert re.search(r"force_destroy\s*=\s*true", s3)
    for flag in (
        "block_public_acls",
        "block_public_policy",
        "ignore_public_acls",
        "restrict_public_buckets",
    ):
        assert re.search(rf"{flag}\s*=\s*true", s3)
    assert 'sse_algorithm = "AES256"' in s3
    assert "aws_s3_bucket_versioning" not in s3
    assert "aws:kms" not in s3


def test_scale_bucket_has_a_tls_only_policy() -> None:
    s3 = _code(_read("s3.tf"))
    assert 'effect    = "Deny"' in s3
    assert 'variable = "aws:SecureTransport"' in s3
    assert 'values   = ["false"]' in s3
    assert "aws_s3_bucket_policy" in s3


def test_lifecycle_expires_checkpoints_in_3_days_keeps_models_and_aborts_multipart() -> None:
    s3 = _code(_read("s3.tf"))
    cp = re.search(r'prefix = "checkpoints/"\s*\}\s*expiration \{\s*days = (\d+)', s3)
    assert cp and cp.group(1) == "3"
    assert 'prefix = "models/"' not in s3  # no expiry rule for models/
    assert re.search(r"days_after_initiation\s*=\s*2\b", s3)
    assert "noncurrent_version_expiration" in s3


def test_the_glue_bucket_is_referenced_by_name_not_owned() -> None:
    code = _code(_tf())
    assert 'glue_bucket         = "stream-aml-glue-${local.account_id}"' in code
    assert not re.search(r'resource\s+"aws_s3_bucket(?:_\w+)?"\s+"glue', code)
    assert not re.search(r'data\s+"aws_s3_bucket"', code)


# --- IAM --------------------------------------------------------------------------------------


def test_no_admin_or_wildcard_policies() -> None:
    code = _code(_tf())
    for banned in (
        "AdministratorAccess",
        "PowerUserAccess",
        "AmazonS3FullAccess",
        "AmazonEC2FullAccess",
    ):
        assert banned not in code
    stripped = re.sub(r'(identifiers\s*=\s*\["\*"\]|type\s*=\s*"\*")', "", code)  # the TLS Deny
    assert '"*"' not in stripped.replace('"s3:*"', "")
    attached = set(re.findall(r"arn:aws:iam::aws:policy/([A-Za-z0-9_${}.\-]+)", code))
    assert attached == {
        "AmazonEKSClusterPolicy",
        "${each.key}",  # the node role's three, listed in the for_each
        "${var.ebs_csi_policy}",
    }
    node = _code(_read("iam.tf"))
    for name in (
        "AmazonEKSWorkerNodePolicy",
        "AmazonEC2ContainerRegistryPullOnly",
        "AmazonEKS_CNI_Policy",
    ):
        assert f'"{name}"' in node


def test_ebs_csi_policy_is_v2_by_default_with_the_old_one_as_the_only_alternative() -> None:
    (body,) = _blocks(_read("variables.tf"), r'variable "ebs_csi_policy"')
    assert re.search(r'default\s*=\s*"AmazonEBSCSIDriverPolicyV2"', body)
    assert '["AmazonEBSCSIDriverPolicyV2", "AmazonEBSCSIDriverPolicy"]' in body


def test_pod_identity_trust_policy_is_the_documented_one() -> None:
    iam = _code(_read("iam.tf"))
    assert '"pods.eks.amazonaws.com"' in iam
    assert 'actions = ["sts:AssumeRole", "sts:TagSession"]' in iam
    assert "aws:RequestTag/kubernetes-namespace" in iam
    assert "aws:RequestTag/kubernetes-service-account" in iam
    assert '"eks.amazonaws.com"' in iam and '"ec2.amazonaws.com"' in iam


def test_service_account_defaults_are_aml_flink_replayer_mlflow_agent() -> None:
    (body,) = _blocks(_read("variables.tf"), r'variable "service_accounts"')
    for sa in ("flink", "replayer", "mlflow", "agent"):
        assert re.search(rf'{sa}\s*=\s*\{{\s*namespace = "aml", name = "{sa}"\s*\}}', body)


def test_workload_policies_are_scoped_to_their_prefixes() -> None:
    iam = _code(_read("iam.tf"))
    (flink,) = _blocks(iam, r'data "aws_iam_policy_document" "flink"')
    assert '"${aws_s3_bucket.scale.arn}/checkpoints/*"' in flink
    assert "models/" not in flink and "s3:PutObject" in flink
    (mlflow,) = _blocks(iam, r'data "aws_iam_policy_document" "mlflow"')
    assert '"${aws_s3_bucket.scale.arn}/models/*"' in mlflow
    assert "checkpoints" not in mlflow and "warehouse" not in mlflow
    (replayer,) = _blocks(iam, r'data "aws_iam_policy_document" "replayer"')
    assert '"arn:aws:s3:::${local.glue_bucket}/warehouse/*"' in replayer
    assert "s3:PutObject" not in replayer and "landing" not in replayer
    for action in ("glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartitions"):
        assert f'"{action}"' in replayer
    assert not re.search(r'"glue:(Create|Update|Delete|Batch)', replayer)
    assert "database/${d}" in replayer and "table/${d}/*" in replayer


def test_the_case_draft_worker_reads_the_warehouse_with_the_replayers_policy_and_nothing_else() -> (
    None
):
    iam = _code(_read("iam.tf"))
    (agent,) = _blocks(iam, r'resource "aws_iam_role_policy" "agent"')
    assert "data.aws_iam_policy_document.replayer.json" in agent
    assert (
        'aws_iam_role.pod["agent"].id' in agent
    )  # its own role, pinned to aml/agent by the trust policy


def test_admin_principal_is_required_validated_and_not_derived_from_the_session() -> None:
    (body,) = _blocks(_read("variables.tf"), r'variable "admin_principal_arn"')
    assert not re.search(r"^\s*default\s*=", body, re.MULTILINE)
    assert "null" not in _code(body)
    assert "arn:aws:iam::[0-9]{12}:(role|user)/.+$" in body
    # D84: access entries accept a role ARN WITH its path (only aws-auth does not)
    assert "aws-reserved" not in _code(body)
    assert "INCLUDING the role's path" in body
    assert "role/managed/AccountFullAccessRole" in body
    assert "admin_principal_arn = var.admin_principal_arn" in _code(_read("profiles.tf"))
    assert "session_context" not in _code(_tf())


def test_node_groups_have_30_minute_timeouts_and_pin_the_template_default_version() -> None:
    code = _code(_read("nodegroups.tf"))
    (ng,) = _blocks(code, r'resource "aws_eks_node_group" "this"')
    (timeouts,) = _blocks(ng, r"\btimeouts")
    for op in ("create", "update", "delete"):
        assert re.search(rf'{op}\s*=\s*"30m"', timeouts)
    # update_default_version stays true while the groups pin default_version (false would make a
    # template edit a silent no-op); the README says why and tells the owner to recreate instead.
    assert re.search(r"update_default_version\s*=\s*true", code)
    assert "version = aws_launch_template.node.default_version" in code


def test_kubernetes_version_is_an_allow_list_of_standard_support_versions() -> None:
    (body,) = _blocks(_read("variables.tf"), r'variable "kubernetes_version"')
    assert 'contains(["1.37", "1.36", "1.35"], var.kubernetes_version)' in body
    assert "kubernetes-versions.html" in body  # the comment says where to refresh the list
    assert re.search(r'default\s*=\s*"1\.36"', body)
    assert "1.34" not in re.findall(r"contains\(\[[^\]]*\]", body)[0]


def test_the_backend_guidance_names_both_backend_config_flags() -> None:
    for text in (_read("versions.tf"), _read("README.md")):
        assert '-backend-config="bucket=<state bucket' in text
        assert '-backend-config="profile=stream-aml"' in text
    assert re.search(r'^\s*key\s*=\s*"scale/terraform.tfstate"', _read("versions.tf"), re.M)
    assert not re.search(r"^\s*profile\s*=", _code(_read("versions.tf")), re.M)  # keys unchanged


def test_the_readme_has_the_live_cluster_warnings_and_the_residual_risks() -> None:
    text = _read("README.md")
    assert "Never edit launch-template inputs (volume size, tags, metadata options)" in text
    assert "no vCPU headroom for the surge node" in text
    assert "Destroy and recreate (`make cloud-down`, `make cloud-up`)" in text
    assert "run `make cloud-down` straight away: the cluster bills ~$0.93/h" in text
    assert "## Residual risks, accepted for now" in text
    risks = text.split("## Residual risks, accepted for now", 1)[1]
    assert "AmazonEKS_CNI_Policy" in risks and "hop" in risks
    assert "not the cluster" in risks and "30 s or more" in risks and "not measured" in risks


# --- outputs, secrets -------------------------------------------------------------------------


def test_outputs_are_the_contract() -> None:
    names = set(re.findall(r'^output\s+"(\w+)"', _read("outputs.tf"), re.MULTILINE))
    assert names == {
        "cluster_name",
        "region",
        "node_profile",
        "node_vcpus",
        "bucket",
        "glue_bucket",
        "ecr_repositories",
        "pod_identity_service_accounts",
        "vpc_id",
    }
    assert not re.search(r"sensitive|secret|password|token", _code(_read("outputs.tf")), re.I)


def test_no_anthropic_key_and_no_auto_approve_in_the_root() -> None:
    everything = _tf() + _read("README.md")
    assert "ANTHROPIC_API_KEY" not in everything
    assert "-auto-approve" not in _code(_tf())
