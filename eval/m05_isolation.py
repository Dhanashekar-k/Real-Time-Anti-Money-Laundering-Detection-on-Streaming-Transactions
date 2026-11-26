"""Tenant-isolation evidence: the test result -> results/M07/<ds>/isolation.json (contract 2.3).
M05's file, results/M05/<ds>/isolation.json, records contract 2.2 and is left as it was.

    uv run python -m eval.m05_isolation [--ds hi_small]

Applies `contracts/postgres_schema.sql` to a throwaway database and runs
`contracts/rls_isolation_test.sql` (it raises on the first broken rule and prints "all N checks
passed"). Records the number of checks in the file, the number the test reported, and the negative
controls (RLS disabled on `cases`; `aml_api` granted the outbox) that the same test must catch.
Nothing is typed in: the counts come from the SQL file and the database's own notice.
"""

from __future__ import annotations

import argparse
import re
import sys
import uuid
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"
_NOTICE = re.compile(r"all (\d+) checks passed")
_CHECK_ID = re.compile(r"'(T\d+)\b")

# One deliberately broken rule per contract 2.3 addition: (the breakage, the check that must catch
# it). Each removes only its own rule, so the named check is what has to notice.
_BANK = "current_setting('app.bank_id', true)"
_USER = "current_setting('app.user_id', true)"
_CASE = f"EXISTS (SELECT 1 FROM cases c WHERE c.case_id = {{t}}.case_id AND c.bank_id = {_BANK})"


def _audit_write(*clauses: str) -> str:
    return (
        "DROP POLICY audit_write ON audit_log; CREATE POLICY audit_write ON audit_log "
        f"FOR INSERT TO aml_api WITH CHECK ({' AND '.join(clauses)})"
    )


def _qa_review(using: str, check: str) -> str:
    return (
        "DROP POLICY qa_review ON qa_samples; CREATE POLICY qa_review ON qa_samples "
        f"FOR UPDATE TO aml_api USING ({using}) WITH CHECK ({check})"
    )


_AUDIT_ACTOR = f"actor = 'reviewer:' || {_USER}"
_AUDIT_BANK = (
    f"(bank_id IS NULL OR bank_id = {_BANK}) AND CASE WHEN case_id IS NULL "
    f"THEN bank_id IS NOT NULL ELSE {_CASE.format(t='audit_log')} END"
)
_QA_OWN = f"bank_id = {_BANK} AND reviewer = {_USER}"
_QA_DONE = "verdict IS NOT NULL AND reviewed_at IS NOT NULL"

CONTROLS_2_3: dict[str, tuple[str, str]] = {
    "audit_bank_unchecked": (_audit_write(_AUDIT_ACTOR), "T13"),
    "audit_actor_unchecked": (_audit_write(_AUDIT_BANK), "T14"),
    "decision_draft_unbound": (
        "ALTER TABLE decisions DROP CONSTRAINT decisions_draft_of_case",
        "T15",
    ),
    "decision_reason_unchecked": (
        "ALTER TABLE decisions DROP CONSTRAINT decisions_reason_code",
        "T16",
    ),
    "feedback_draft_unbound": (
        "ALTER TABLE draft_feedback DROP CONSTRAINT draft_feedback_draft_of_case",
        "T17",
    ),
    "api_marks_the_eval_set": (
        "DROP POLICY tenant_feedback ON draft_feedback; CREATE POLICY tenant_feedback ON "
        f"draft_feedback TO aml_api USING ({_CASE.format(t='draft_feedback')}) "
        f"WITH CHECK ({_CASE.format(t='draft_feedback')} AND reviewer = {_USER})",
        "T18",
    ),
    "feedback_reason_unchecked": (
        "ALTER TABLE draft_feedback DROP CONSTRAINT draft_feedback_reason_codes",
        "T19",
    ),
    "study_reviewer_unchecked": (
        "DROP POLICY tenant_study ON study_events; CREATE POLICY tenant_study ON study_events "
        f"TO aml_api USING ({_CASE.format(t='study_events')}) "
        f"WITH CHECK ({_CASE.format(t='study_events')})",
        "T20",
    ),
    "qa_simulated_prefix_open": (
        _qa_review(f"bank_id = {_BANK} AND reviewed_at IS NULL", f"{_QA_OWN} AND {_QA_DONE}"),
        "T21",
    ),
    "qa_verdict_rewritable": (
        _qa_review(f"bank_id = {_BANK}", f"{_QA_OWN} AND reviewer NOT LIKE 'sim:%' AND {_QA_DONE}"),
        "T23",
    ),
    "maker_checker_case_sensitive": (
        "ALTER TABLE approvals DROP CONSTRAINT approvals_maker_checker; "
        "ALTER TABLE approvals ADD CONSTRAINT approvals_maker_checker "
        "CHECK (decided_by IS NULL OR decided_by <> proposed_by)",
        "T25",
    ),
    "proposal_carries_a_decider": (
        "DROP POLICY approvals_propose ON approvals; CREATE POLICY approvals_propose ON approvals "
        f"FOR INSERT TO aml_api WITH CHECK (bank_id = {_BANK} AND status = 'proposed' "
        f"AND proposed_by = {_USER})",
        "T26",
    ),
    "applied_without_a_decider": (
        "ALTER TABLE approvals DROP CONSTRAINT approvals_decided_has_decider",
        "T27",
    ),
    "approval_used_twice": ("DROP INDEX bank_thresholds_approval_once", "T28"),
    "approval_crosses_banks": (
        "ALTER TABLE bank_thresholds DROP CONSTRAINT bank_thresholds_approval_of_bank",
        "T29",
    ),
    "api_sets_decision_time": ("GRANT INSERT ON decisions TO aml_api", "T30"),
    "api_sets_study_time": ("GRANT INSERT ON study_events TO aml_api", "T31"),
    "api_sets_audit_time": ("GRANT INSERT ON audit_log TO aml_api", "T32"),
}


def count_checks(sql_text: str) -> int:
    """The number of distinct check ids (`'T1 ...'`) the test file can raise."""
    return len(set(_CHECK_ID.findall(sql_text)))


def parse_notice(text: str) -> int | None:
    m = _NOTICE.search(text)
    return int(m.group(1)) if m else None


def run_isolation(admin: Any, make_db: Any, drop_db: Any) -> dict[str, Any]:
    """Run the test and its negative controls; `admin(dbname)` opens an autocommit connection."""
    import psycopg

    test_sql = (CONTRACTS / "rls_isolation_test.sql").read_text()
    schema = (CONTRACTS / "postgres_schema.sql").read_text()
    result: dict[str, Any] = {"checks_in_file": count_checks(test_sql)}

    def fresh() -> str:
        name = f"aml_iso_{uuid.uuid4().hex[:8]}"
        make_db(name)
        with admin(name) as c:
            c.execute(schema)
        return name

    name = fresh()
    try:
        notices: list[str] = []
        with admin(name) as c:
            c.add_notice_handler(lambda n: notices.append(n.message_primary or ""))
            result["postgres_version"] = c.execute("SHOW server_version").fetchone()[0]
            try:
                c.execute(test_sql)
                result["raised"] = None
            except psycopg.errors.RaiseException as exc:
                result["raised"] = str(exc).splitlines()[0]
        result["checks_reported_passed"] = next(
            (n for n in map(parse_notice, notices) if n is not None), None
        )
        result["passed"] = (
            result["raised"] is None
            and result["checks_reported_passed"] == result["checks_in_file"]
        )
    finally:
        drop_db(name)

    controls = {}
    for label, (breakage, expected) in {
        "rls_disabled_on_cases": ("ALTER TABLE cases DISABLE ROW LEVEL SECURITY", "T1"),
        "api_granted_the_outbox": ("GRANT SELECT ON case_jobs TO aml_api", "T11"),
        **CONTROLS_2_3,
    }.items():
        name = fresh()
        try:
            with admin(name) as c:
                c.execute(breakage)
                try:
                    c.execute(test_sql)
                    controls[label] = {"caught": False}
                except psycopg.errors.RaiseException as exc:
                    check = str(exc).split()[0]
                    # caught means caught by the rule's OWN check, not by some other failure
                    controls[label] = {"caught": check == expected, "check": check}
        finally:
            drop_db(name)
    result["negative_controls"] = controls
    result["passed"] = result["passed"] and all(v["caught"] for v in controls.values())
    return result


def main(argv: list[str] | None = None) -> int:
    from psycopg import sql

    from batch.spark import common
    from tests.integration.conftest import admin

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--out", type=Path)
    args = p.parse_args(argv)

    def make_db(name: str) -> None:
        with admin() as c:
            c.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))

    def drop_db(name: str) -> None:
        with admin() as c:
            c.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )

    doc = run_isolation(admin, make_db, drop_db)
    doc.update(common.provenance())
    out = args.out or common.ROOT / "results" / "M07" / args.ds / "isolation.json"
    common.write_json(out, doc)
    print(
        f"wrote {out}: {doc['checks_reported_passed']}/{doc['checks_in_file']} checks, "
        f"passed={doc['passed']}"
    )
    return 0 if doc["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
