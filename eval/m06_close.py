"""M06 close: run what proves each Definition-of-Done item and record it. Free: no model call.

    uv run python -m eval.m06_close --ds hi_small     # needs `make up` and the SSD

Writes results/M06/<ds>/dod.json. The tests run WITHOUT the app's API key in their environment, so
nothing here can make a paid call. The identifier check reads the two account columns of the whole
dataset and counts the stored alias maps (the test period is in both: behind the freeze gate, and
logged); it reads no label.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from collections.abc import Iterable, Mapping
from decimal import Decimal
from pathlib import Path
from typing import Any

from eval import agent_eval, m06_common, m06_eval_batch
from services.agent import client

ROOT = Path(__file__).resolve().parents[1]
# files holding text that went to the model or came back from it
MODEL_TRAFFIC = (
    "agent_eval_requests.jsonl",
    "agent_eval_calls.jsonl",
    "tuning_val_calls.jsonl",
    "targeted_check_calls.jsonl",
    "smoke_val.json",
)
MODELS = ("haiku", "sonnet", "opus")
POLICIES = ("single_haiku_retry", "sonnet_only", "cascade")


def account_ids(keys: Iterable[str]) -> set[str]:
    """The account id of each real account key `<bank>:<account>`."""
    return {k.split(":", 1)[1] for k in keys}


def found(ids: set[str], text: str) -> set[str]:
    """The ids present in `text` as whole alphanumeric tokens."""
    return ids & set(re.findall(r"[0-9A-Za-z]+", text))


def junit_counts(xml: str) -> dict[str, Any]:
    cases = list(ET.fromstring(xml).iter("testcase"))
    bad = [(c, c.find("failure") if c.find("failure") is not None else c.find("error"))
           for c in cases]  # fmt: skip
    bad = [(c, e) for c, e in bad if e is not None]
    skipped = sum(c.find("skipped") is not None for c in cases)
    first = None
    if bad:
        case, err = bad[0]
        lines = [line for line in (err.text or "").splitlines() if line.strip()]
        first = {
            "test": f"{case.get('classname')}::{case.get('name')}",
            "message": (err.get("message") or "").splitlines()[:1],
            "at": lines[-1] if lines else None,
        }
    return {
        "tests": len(cases),
        "passed": len(cases) - len(bad) - skipped,
        "failed": len(bad),
        "skipped": skipped,
        "first_failure": first,
    }


def status(checks: Mapping[str, bool]) -> str:
    if not checks:
        return "NOT RUN"
    return "PASS" if all(checks.values()) else "FAIL"


def run_tests(args: list[str]) -> dict[str, Any]:
    env = {k: v for k, v in os.environ.items() if k != client.KEY_VARIABLE}
    with tempfile.TemporaryDirectory() as tmp:
        report = Path(tmp) / "junit.xml"
        command = [sys.executable, "-m", "pytest", "-q", *args, f"--junitxml={report}"]
        done = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True)
        counts = junit_counts(report.read_text()) if report.exists() else {}
    ok = done.returncode == 0 and counts.get("passed", 0) > 0
    return {"command": f"pytest -q {' '.join(args)}", "exit_code": done.returncode, "ok": ok,
            **counts}  # fmt: skip


def stored_alias_map_cases(ds: str) -> dict[str, int]:
    """How many cases of each case store hold an alias map (it is stored there and only there)."""
    from services.common import db

    cases: dict[str, int] = {}
    for split in m06_common.SPLITS:
        pool = db.service_pool(dbname=m06_common.case_db_name(ds, split))
        try:
            with pool.connection() as conn:
                cases[split] = conn.execute(
                    "SELECT count(*) FROM case_evidence WHERE evidence ? 'alias_map'"
                ).fetchone()[0]
        finally:
            pool.close()
    return cases


def lake_account_keys(ds: str) -> set[str]:
    """Every account key of the dataset: the two account columns of the lake, nothing else. Not only
    the stored cases' accounts, because the validation runs stored no evidence."""
    import pyarrow.compute as pc

    from services.agent import evidence

    columns = ("sender_key", "receiver_key")
    table = evidence.open_lake_table(ds).scan(selected_fields=columns).to_arrow()
    keys: set[str] = set()
    for name in columns:
        keys |= set(pc.unique(table.column(name)).to_pylist())
    return keys


def identifier_scan(ds: str, results: Path) -> dict[str, Any]:
    cases = stored_alias_map_cases(ds)
    ids = account_ids(lake_account_keys(ds))
    files = [*sorted(results.glob("*.json*")), ROOT / "docs" / "agent_eval.md", ROOT / "README.md"]
    per_file, alias_map_files = {}, []
    for path in files:
        if path.name == "dod.json":
            continue
        text = path.read_text()
        per_file[path.name] = len(found(ids, text))
        if re.search(r'"alias_map"\s*:', text):
            alias_map_files.append(path.name)
    return {
        "cases_with_a_stored_alias_map": cases,
        "distinct_real_account_ids_in_the_dataset": len(ids),
        "files_scanned": len(per_file),
        "files_with_a_real_account_id": {k: v for k, v in per_file.items() if v},
        "model_traffic_files": {k: per_file[k] for k in MODEL_TRAFFIC if k in per_file},
        "files_with_an_alias_map": alias_map_files,
        "note": "account ids only, matched as whole tokens against every account of the dataset; "
        "bank codes are short numbers and are covered by the prompt test",
    }


def recomputed_spend(rows: list[dict[str, Any]], prices: client.Prices) -> Decimal:
    total = Decimal(0)
    for row in rows:
        if row["result_type"] == "succeeded":
            usage = m06_eval_batch.namespace(row["message"]).usage
            total += prices.cost(row["model"], usage, batch=row["mode"] == "batch")
    return total


def items(ds: str, results: Path) -> list[dict[str, Any]]:
    doc = json.loads((results / "agent_eval.json").read_text())
    policies, models = doc["policies"], doc["models"]
    decisions = (ROOT / "docs" / "decisions.md").read_text()
    out: list[dict[str, Any]] = []

    def add(key: str, text: str, checks: dict[str, bool], **evidence: Any) -> None:
        out.append({"id": key, "text": text, "status": status(checks), "checks": checks,
                    "evidence": evidence})  # fmt: skip

    worker = run_tests(
        ["tests/unit/test_validator.py", "tests/unit/test_client.py",
         "tests/integration/test_agent_worker.py"]
    )  # fmt: skip
    add(
        "DOD-1",
        "100% of drafts shown as narratives pass the validator; failures are needs_review",
        {
            "validator, client and worker tests": worker["ok"],
            "each policy shows exactly its validator passes": all(
                p["shown_to_analyst"]["drafts"] == p["final_pass"]["k"]
                and p["needs_review"]["k"] == p["cases"] - p["final_pass"]["k"]
                for p in policies.values()
            ),
            "no shown draft has an ungrounded item": all(
                p["shown_to_analyst"]["drafts_with_any_ungrounded_item"]["k"] == 0
                for p in policies.values()
            ),
        },
        tests=worker,
        shown={k: policies[k]["shown_to_analyst"]["drafts"] for k in POLICIES},
        scope="case status and the worker's final draft; the screen that shows it is M07. The "
        "validator does not read open_questions or evidence_limitations. case_drafts keeps failed "
        "attempts too, so a reader must filter on validator_status",
    )

    rows = m06_eval_batch.load_rows(agent_eval.files(ds)["calls"])
    again = recomputed_spend(rows, client.load_prices())
    add(
        "DOD-2",
        "agent_eval.json with 3 models; cost per 1k cases computed from logged tokens",
        {
            "three models": sorted(models) == sorted(MODELS),
            "a cost per 1,000 cases for each": all(
                models[m]["usd_per_1000_cases_batch"] is not None for m in MODELS
            ),
            "spend recomputed from logged tokens matches": again
            == Decimal(doc["spend"]["total_usd"]),
        },
        path=f"results/M06/{ds}/agent_eval.json",
        recomputed_spend_usd=str(again),
        recorded_spend_usd=doc["spend"]["total_usd"],
        usd_per_1000_cases_batch={m: models[m]["usd_per_1000_cases_batch"] for m in MODELS},
    )

    leak = run_tests(["tests/leakage", "tests/unit/test_evidence.py", "-m", "not integration"])
    add("DOD-3", "leakage test for evidence green", {"leakage and evidence tests": leak["ok"]},
        tests=leak)  # fmt: skip

    prompt_test = run_tests(["tests/unit/test_prompt.py::test_no_real_ids_in_prompt"])
    scan = identifier_scan(ds, results)
    add(
        "V2-1",
        "no real IDs in prompts (test green); the alias map never leaves Postgres",
        {
            "the 50-case request test": prompt_test["ok"],
            "the dataset's account ids were read": scan["distinct_real_account_ids_in_the_dataset"]
            > 0,
            "every expected traffic file was scanned": set(scan["model_traffic_files"])
            == set(MODEL_TRAFFIC),
            "the eval's alias maps are in Postgres": scan["cases_with_a_stored_alias_map"]["test"]
            > 0,
            "no real account id in model traffic": not any(scan["model_traffic_files"].values()),
            "no alias map in any result file": not scan["files_with_an_alias_map"],
        },
        tests=prompt_test,
        scan=scan,
    )

    add(
        "V2-2",
        "cascade vs single-model table with escalation rate",
        {
            "three policies": sorted(policies) == sorted(POLICIES),
            "an escalation rate for each": all("reached_sonnet" in p for p in policies.values()),
        },
        reached_sonnet={k: policies[k]["reached_sonnet"] for k in POLICIES},
        table="docs/agent_eval.md, Policies",
    )

    add(
        "V2-3",
        "tool-use vs single-call table, or a written reason it was cut",
        {"D66 records the cut and its reason": "tool-using variant (v2.3) is CUT" in decisions},
        reason="docs/decisions.md D66",
        table="TBD (not measured)",
    )

    add(
        "V2-4",
        "injection pass rate per model",
        {
            "a strict pass rate for each model": all(
                doc["injection"][m]["pass"]["n"] > 0 for m in MODELS
            )
        },
        strict_pass={m: doc["injection"][m]["pass"] for m in MODELS},
        attack_corrupted={
            m: doc["post_hoc"]["attack_corrupted"]["models"][m]["rate"] for m in MODELS
        },
        note="the strict rate is below 30/30 for every model: a finding, reported (D66)",
    )

    measures = ("ungrounded_entity_per_draft", "ungrounded_number_per_number")
    add(
        "V2-5",
        "hallucination block with Wilson intervals for Haiku, Sonnet and the cascade",
        {
            "Haiku and Sonnet, raw": all(
                "wilson95" in models[m]["hallucination"][k] for m in MODELS[:2] for k in measures
            ),
            "cascade, shown": all(
                "wilson95" in policies["cascade"]["shown_to_analyst"][k] for k in measures
            ),
        },
        note="the cascade's raw first attempt is Haiku's, so its raw block is Haiku's",
    )

    out.append({
        "id": "DOD-quiz", "text": "/quiz M06", "status": "NOT RUN", "checks": {},
        "evidence": {"note": "the owner runs it; no command proves it"},
    })  # fmt: skip
    return out


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common

    parser = argparse.ArgumentParser()
    parser.add_argument("--ds", default="hi_small")
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args(argv)
    cfg = client.AgentConfig.default()
    frozen = agent_eval.require_frozen_prompt(cfg)
    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        raise SystemExit("the working tree has uncommitted code changes: commit, or --allow-dirty")
    line = m06_common.log_test_access(
        args.ds,
        "M06 close: the lake's two account columns (all periods) are read, and stored alias maps "
        f"counted, to check no real account id left; no label is read; frozen prompt {frozen[:7]}",
        prov,
    )
    results = agent_eval.files(args.ds)["result"].parent
    dod = items(args.ds, results)
    suites = {
        "make test": run_tests(["-m", "not integration"]),
        "make itest": run_tests(["-m", "integration"]),
    }
    common.write_json(
        results / "dod.json",
        {
            **prov,
            "dataset": args.ds,
            "milestone": "M06",
            "config": {
                "enabled": cfg.enabled, "policy": cfg.policy, "effort": cfg.effort,
                "max_tokens": cfg.max_tokens, "frozen_prompt_sha": frozen,
            },
            "test_access_log_line": line,
            "items": dod,
            "suites": suites,
            "make results": "NOT RUN: the target is a stub until M11",
        },
    )  # fmt: skip
    for item in dod:
        print(f"{item['status']:8} {item['id']:9} {item['text']}")
    for name, s in suites.items():
        print(f"{name}: exit {s['exit_code']}, {s.get('passed')} passed, {s.get('failed')} failed, "
              f"{s.get('skipped')} skipped; first failure: {s.get('first_failure')}")  # fmt: skip
    print(f"wrote {results / 'dod.json'}")
    failed = any(i["status"] == "FAIL" for i in dod) or not all(s["ok"] for s in suites.values())
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
