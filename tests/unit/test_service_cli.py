"""The command lines the harnesses build must parse (a rejected flag killed a hot-swap run)."""

import pytest

from services.alerts import main as alerts_main
from services.scorer import main as scorer_main

pytestmark = pytest.mark.unit


def test_the_scorer_accepts_every_flag_the_harnesses_and_ops_pass():
    args = scorer_main.build_parser().parse_args(
        ["--topic-prefix", "p.", "--dbname", "d", "--alias", "champion_demo",
         "--attestation", "/tmp/a.json", "--allow-unattested", "1", "--poll-model-s", "5",
         "--summary", "/tmp/s.json", "--metrics-port", "18201", "--idle-exit", "30",
         "--group", "scorer"]
    )  # fmt: skip
    assert args.allow_unattested == "1" and args.poll_model_s == 5.0


def test_the_alert_service_accepts_every_flag_the_harnesses_and_ops_pass():
    args = alerts_main.build_parser().parse_args(
        ["--topic-prefix", "p.", "--dbname", "d", "--group", "alerts-redelivery",
         "--idle-exit", "40", "--summary", "/tmp/s.json", "--metrics-port", "18202",
         "--allow-threshold-model-mismatch"]
    )  # fmt: skip
    assert args.group == "alerts-redelivery"
