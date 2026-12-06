"""The bank registry (config/banks.yaml, D88): the real file, and a synthetic third bank to show a
new bank is config only. The synthetic bank is a placeholder `D`, not any real bank's format."""

import textwrap
from pathlib import Path

import pytest
import yaml

from stream import banks

pytestmark = pytest.mark.unit


def mapping(
    tmp_path: Path, bank_id: str, topic: str, first: int | None, count: int = 3, file: str = ""
) -> Path:
    doc: dict = {"bank_id": bank_id, "mapping_version": "x-1", "source": {"topic": topic}}
    if first is not None:
        doc["output"] = {"canonical_partitions": {"first": first, "count": count}}
    path = tmp_path / (file or f"bank_{bank_id.lower()}.yaml")
    path.write_text(yaml.safe_dump(doc))
    return path


def registry(tmp_path: Path, extra: str = "", a_first: int = 0) -> Path:
    mapping(tmp_path, "A", "bank_a.raw", a_first, 6)
    mapping(tmp_path, "B", "bank_b.raw", 6, 6)
    path = tmp_path / "banks.yaml"
    path.write_text(
        textwrap.dedent(
            """
            canonical_topic: {min_partitions: 12}
            banks:
              A: {mapping: bank_a.yaml, raw_partitions: 6, raw_retention_hours: 24,
                  connector: {service: connector-a, metrics_port: 18101}}
              B: {mapping: bank_b.yaml, raw_partitions: 6, raw_retention_hours: 24,
                  connector: {service: connector-b, metrics_port: 18102}}
            """
        )
        + extra
    )
    return path


def test_the_real_registry_holds_a_b_and_c_and_matches_their_mappings() -> None:
    reg = banks.load()
    assert list(reg.banks) == ["A", "B", "C"]
    assert reg.banks["A"].raw_topic == "bank_a.raw" and reg.banks["B"].raw_topic == "bank_b.raw"
    assert reg.banks["C"].raw_topic == "bank_c.raw"
    assert (reg.banks["A"].canonical_first, reg.banks["A"].canonical_count) == (0, 6)
    assert (reg.banks["B"].canonical_first, reg.banks["B"].canonical_count) == (6, 6)
    assert (reg.banks["C"].canonical_first, reg.banks["C"].canonical_count) == (12, 6)
    assert reg.banks["C"].raw_partitions == 3  # the live topic (a range is a multiple of it)
    assert reg.canonical_partitions() == 18  # tx.canonical grew from 12 for Bank C (D88)
    assert [b.service for b in reg.banks.values()] == [
        "connector-a", "connector-b", "connector-c",
    ]  # fmt: skip


def test_a_third_bank_is_config_only_and_grows_tx_canonical(tmp_path: Path) -> None:
    extra = (
        "  D: {mapping: bank_d.yaml, raw_partitions: 3, raw_retention_hours: 24,\n"
        "      connector: {service: connector-d, metrics_port: 18103}}\n"
    )
    path = registry(tmp_path, extra)
    mapping(tmp_path, "D", "bank_d.raw", 12, 3)
    reg = banks.load(path, root=tmp_path)
    assert list(reg.banks) == ["A", "B", "D"]
    assert reg.canonical_partitions() == 15
    assert ("bank_d.raw", 3, 24 * banks.HOUR_MS) in reg.topic_rows()


@pytest.mark.parametrize(
    ("what", "error"),
    [
        ("overlap", "overlapping"),
        ("port", "metrics_port"),
        ("service", "service"),
        ("topic", "raw_topic"),
        ("multiple", "multiple"),
        ("id", "says bank_id"),
    ],
)
def test_a_wrong_registry_is_refused_before_anything_starts(
    tmp_path: Path, what: str, error: str
) -> None:
    port, service, topic, first, count = 18103, "connector-d", "bank_d.raw", 12, 3
    parts, mapping_id = 3, "D"
    if what == "overlap":
        first = 10
    elif what == "port":
        port = 18101
    elif what == "service":
        service = "connector-a"
    elif what == "topic":
        topic = "bank_a.raw"
    elif what == "multiple":
        parts = 4
    elif what == "id":
        mapping_id = "Z"
    extra = (
        f"  D: {{mapping: bank_d.yaml, raw_partitions: {parts}, raw_retention_hours: 24,\n"
        f"      connector: {{service: {service}, metrics_port: {port}}}}}\n"
    )
    path = registry(tmp_path, extra)
    mapping(tmp_path, mapping_id, topic, first, count, file="bank_d.yaml")
    with pytest.raises(banks.RegistryError, match=error):
        banks.load(path, root=tmp_path)


def test_a_missing_mapping_or_a_stray_key_is_refused(tmp_path: Path) -> None:
    extra = (
        "  E: {mapping: nope.yaml, raw_partitions: 3, raw_retention_hours: 1,\n"
        "      connector: {service: connector-e, metrics_port: 18104}}\n"
    )
    path = registry(tmp_path, extra)
    with pytest.raises(banks.RegistryError, match="does not exist"):
        banks.load(path, root=tmp_path)
    path.write_text(path.read_text() + "typo: 1\n")
    with pytest.raises(banks.RegistryError):
        banks.load(path, root=tmp_path)


def test_the_cli_prints_what_topics_sh_and_make_read(tmp_path: Path, capsys) -> None:  # noqa: ANN001
    assert banks.main(["topics"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out == [
        f"raw bank_a.raw 6 {24 * banks.HOUR_MS}",
        f"raw bank_b.raw 6 {24 * banks.HOUR_MS}",
        f"raw bank_c.raw 3 {24 * banks.HOUR_MS}",
        "canonical 18",
    ]
    assert (
        banks.main(["services"]) == 0
        and capsys.readouterr().out.strip() == "connector-a connector-b connector-c"
    )
    assert banks.main(["check", "--registry", str(tmp_path / "missing.yaml")]) == 1
