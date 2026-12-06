"""tools/onboarding_diffstat.py: the classification of one commit's paths."""

import pytest

from tools import onboarding_diffstat as od

pytestmark = pytest.mark.unit

STAT = """\
 config/banks.yaml                                 |  5 ++
 connectors/banks/bank_c.yaml                      | 52 ++++++++++++++++
 infra/compose/docker-compose.yml                  | 27 +++++++-
 infra/compose/prometheus.yml                      |  2 +-
 results/M03/hi_small/replay_20261206T035111Z.json | 76 +++++++++++++++++++++++
 results/M05/hi_small/attestation.json             |  4 +-
 7 files changed, 164 insertions(+), 6 deletions(-)
"""


def test_the_bank_c_files_are_four_config_two_results_in_this_sample_and_no_code() -> None:
    files = od.by_class(od.paths_from_stat(STAT))
    assert [len(files[c]) for c in ("config", "results", "code")] == [4, 2, 0]
    assert files["config"][0] == "config/banks.yaml"
    assert "infra/compose/prometheus.yml" in files["config"]


def test_a_python_java_or_unknown_file_is_code_and_a_results_json_is_not_config() -> None:
    got = {p: od.classify(p) for p in (
        "stream/connectors/main.py", "stream/flink-features/pom.xml", "Makefile", "docs/x.md",
        "web/src/App.tsx", "infra/helm/apps/values.yaml", "results/M10/x.json", "a/b.unknown",
    )}  # fmt: skip
    assert got == {
        "stream/connectors/main.py": "code", "stream/flink-features/pom.xml": "code",
        "Makefile": "code", "docs/x.md": "code", "web/src/App.tsx": "code",
        "infra/helm/apps/values.yaml": "config", "results/M10/x.json": "results",
        "a/b.unknown": "code",
    }  # fmt: skip


def test_renames_binary_files_and_the_summary_line_are_read() -> None:
    stat = (
        " old/a.py => new/a.py | 2 +-\n"
        " src/{x => y}/b.yaml   | 4 ++--\n"
        " logo.png              | Bin 0 -> 12 bytes\n"
        " 3 files changed, 3 insertions(+), 3 deletions(-)\n"
    )
    assert od.paths_from_stat(stat) == ["new/a.py", "src/y/b.yaml", "logo.png"]


def test_an_abbreviated_path_stops_the_run_instead_of_being_guessed() -> None:
    with pytest.raises(od.StatError):
        od.paths_from_stat(" .../compose/docker-compose.yml | 27 +++++++-\n")


def test_the_record_counts_and_names_the_script(monkeypatch) -> None:
    doc = od.record("HEAD", stat=STAT)
    assert (doc["config_files"], doc["results_files"], doc["code_files"]) == (4, 2, 0)
    assert doc["script"] == "tools/onboarding_diffstat.py" and len(doc["script_blob_sha"]) == 40
