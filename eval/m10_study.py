"""The triage study's data side (M10 B3 to B6): select the cases, assign them, seed the study
database, reset a reviewer, export the raw table and write the summary.

    uv run python -m eval.m10_study seed --reviewers 4 [--db aml_m10_study] [--recreate]
    uv run python -m eval.m10_study seed --reviewers R0-dryrun --db aml_m10_dryrun --recreate
    uv run python -m eval.m10_study reset --reviewer R2 [--db aml_m10_study]
    uv run python -m eval.m10_study export  [--db ...] [--out results/M10/triage_raw.csv]
    uv run python -m eval.m10_study summary [--db ...] [--csv results/M10/triage_raw.csv]

The rule that picks the cases is in docs/triage_study.md (section 2) and was committed before this
file ran. It reads which cases are laundering and of which type (it has to, to balance 20 and 20)
and whether a saved draft passes today's validator; it never reads whether a draft's own pattern
label was right. The M06 case database is only read. No model is called (the drafts are the
replies M06 already paid for); a fallback that would call one is not built, because the pool is
large enough (the run says so in `study_setup.json`).

The ground truth goes into `study_truth`, which the API's database role cannot read. The export
and the summary are run as the service role. Summary numbers describe what happened (medians and
counts with their n); there is no test statistic anywhere in this file.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import statistics
import subprocess
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from batch.spark import common

ROOT = common.ROOT
RULE_VERSION = "m10-study-v1"
POLICY = "sonnet_only"  # config/agent.yaml (D66); the saved cascade replies exist too
SOURCE_DB = "aml_m06_hi_small"
STUDY_DB = "aml_m10_study"
DS = "hi_small"
SAMPLE = "results/M06/hi_small/agent_eval_sample.json"
TRUTH = "results/M06/hi_small/case_truth.json"
REPLIES = "results/M06/hi_small/agent_eval_calls.jsonl"
REQUESTS = "results/M06/hi_small/agent_eval_requests.jsonl"
EXCLUDED = frozenset({12, 1})  # truth printed before (case 12: D72; case 1: this build session)
FIRST_FULL_TEST_DAY = "2022-09-09"
PATTERNS = (
    "BIPARTITE",
    "CYCLE",
    "FAN_IN",
    "FAN_OUT",
    "GATHER_SCATTER",
    "RANDOM",
    "SCATTER_GATHER",
    "STACK",
)
N_PER_KIND = 20
QUARTERS = 4
DRAFT_KEPT_RATIO = 0.10
PROTOCOL = "docs/triage_study.md"
ORIGINAL_PROTOCOL = "4c45bce"  # the commit the protocol was first complete in
AMENDMENTS = {"amendment_1_timing": "## 8. Amendment 1 (2026-12-04)"}  # id -> its heading
DRYRUN_PREFIX = "R0-"


# --- selection (pure) -----------------------------------------------------------------------------


@dataclass(frozen=True)
class Candidate:
    case_id: int
    kind: str  # "clean" (laundering, one pattern type) or "false_positive"
    pattern: str | None  # one of PATTERNS for a laundering case
    passed: bool = True  # the draft of the production policy passes today's validator


def rank(case_id: int) -> str:
    return hashlib.sha256(f"{RULE_VERSION}:{case_id}".encode()).hexdigest()


def normalize_pattern(label: str) -> str:
    return label.replace("-", "_")


@dataclass(frozen=True)
class Selection:
    laundering: list[int]  # in round-robin order
    false_positive: list[int]  # in rank order
    practice_laundering: int
    practice_false_positive: int

    @property
    def pool(self) -> list[int]:
        return [*self.laundering, *self.false_positive]


def select(candidates: Sequence[Candidate]) -> Selection:
    eligible = [c for c in candidates if c.passed and c.case_id not in EXCLUDED]
    by_pattern: dict[str, list[Candidate]] = {p: [] for p in PATTERNS}
    for c in sorted((c for c in eligible if c.kind == "clean"), key=lambda c: rank(c.case_id)):
        if c.pattern not in by_pattern:
            raise ValueError(f"case {c.case_id}: unknown pattern {c.pattern!r}")
        by_pattern[c.pattern].append(c)
    stream: list[int] = []  # the round robin over pattern types, alphabetical, lowest rank first
    depth = 0
    while any(len(v) > depth for v in by_pattern.values()):
        stream += [by_pattern[p][depth].case_id for p in PATTERNS if len(by_pattern[p]) > depth]
        depth += 1
    fps = [
        c.case_id
        for c in sorted(
            (c for c in eligible if c.kind == "false_positive"), key=lambda c: rank(c.case_id)
        )
    ]
    if len(stream) < N_PER_KIND + 1 or len(fps) < N_PER_KIND + 1:
        raise RuntimeError(
            f"only {len(stream)} laundering and {len(fps)} false-positive cases pass; the study "
            f"needs {N_PER_KIND + 1} of each (20 and a practice case). The fallback of the "
            "protocol (draft more with the production policy, cap $0.50) is not built."
        )
    return Selection(
        laundering=stream[:N_PER_KIND],
        false_positive=fps[:N_PER_KIND],
        practice_laundering=stream[N_PER_KIND],
        practice_false_positive=fps[N_PER_KIND],
    )


def quarters(sel: Selection) -> list[list[int]]:
    """Four blocks of 10: the i-th laundering and the i-th false positive go to quarter i mod 4, so
    each has 5 and 5 and the round robin keeps the pattern types spread."""
    q: list[list[int]] = [[] for _ in range(QUARTERS)]
    for i, c in enumerate(sel.laundering):
        q[i % QUARTERS].append(c)
    for i, c in enumerate(sel.false_positive):
        q[i % QUARTERS].append(c)
    return q


# reviewer number -> (first block, second block), each (mode, quarter index 0..3)
PLAN: dict[int, tuple[tuple[str, int], tuple[str, int]]] = {
    1: (("baseline", 0), ("assisted", 1)),
    2: (("assisted", 3), ("baseline", 2)),
    3: (("baseline", 1), ("assisted", 0)),
    4: (("assisted", 2), ("baseline", 3)),
    5: (("baseline", 0), ("assisted", 3)),
}


def block_order(reviewer: str, cases: Sequence[int]) -> list[int]:
    """A fixed shuffle of a block that depends on the reviewer and the case only."""
    return sorted(cases, key=lambda c: hashlib.sha256(f"{reviewer}:{c}".encode()).hexdigest())


@dataclass(frozen=True)
class Assignment:
    reviewer: str
    source_case_id: int
    mode: str
    position: int
    practice: bool


def assignments(
    reviewer: str,
    number: int,
    sel: Selection,
    practice_modes: tuple[str, str] = ("baseline", "assisted"),
) -> list[Assignment]:
    """The 22 cases of one reviewer: 2 practice (positions 1, 2), then two blocks of 10."""
    q = quarters(sel)
    out = [
        Assignment(reviewer, sel.practice_laundering, practice_modes[0], 1, True),
        Assignment(reviewer, sel.practice_false_positive, practice_modes[1], 2, True),
    ]
    position = 3
    for mode, quarter in PLAN[number]:
        for case in block_order(reviewer, q[quarter]):
            out.append(Assignment(reviewer, case, mode, position, False))
            position += 1
    return out


def balance_facts(n: int, sel: Selection) -> dict[str, Any]:
    """How the plan for `n` reviewers covers the pool (the protocol states the same facts)."""
    seen: dict[int, Counter[str]] = defaultdict(Counter)
    for k in range(1, n + 1):
        for a in assignments(f"R{k}", k, sel):
            if not a.practice:
                seen[a.source_case_id][a.mode] += 1
    return {
        "reviewers": n,
        "cases_seen_in_both_modes": sum(1 for c in seen.values() if len(c) == 2),
        "cases_seen_in_one_mode_only": sum(1 for c in seen.values() if len(c) == 1),
        "cases_seen_three_times": sum(1 for c in seen.values() if sum(c.values()) == 3),
        "views": sum(sum(c.values()) for c in seen.values()),
        "baseline_first": sum(1 for k in range(1, n + 1) if k % 2 == 1),
        "assisted_first": sum(1 for k in range(1, n + 1) if k % 2 == 0),
    }


# --- the candidates, from the saved M06 evidence -----------------------------------------------


def _read(path: str) -> Any:
    return json.loads((ROOT / path).read_text())


def candidates_from_saved(conn: Any, log: Callable[[str], None] = print) -> list[Candidate]:
    """Every candidate of the rule, with `passed` from re-validating its saved production-policy
    reply against today's validator and the stored evidence."""
    from anthropic.types import Message

    from services.agent import client, drafts, evidence, prompt

    prices = client.load_prices()
    prompt_version = client.AgentConfig.default().prompt_version
    sample_ids = {c["case_id"] for c in _read(SAMPLE)["cases"]}
    truth = {c["case_id"]: c for c in _read(TRUTH)["cases"]}
    replies = {
        r["custom_id"]: r for r in map(json.loads, (ROOT / REPLIES).read_text().splitlines())
    }
    requests = {
        r["case_id"]: r["user"] for r in map(json.loads, (ROOT / REQUESTS).read_text().splitlines())
    }
    out: list[Candidate] = []
    for case_id in sorted(sample_ids):
        t = truth[case_id]
        if t["tail"] or t["case_day"] < FIRST_FULL_TEST_DAY or t["kind"] not in (
            "clean", "false_positive",
        ):  # fmt: skip
            continue
        pattern = normalize_pattern(t["label"]) if t["kind"] == "clean" else None
        passed = False
        have = conn.execute("SELECT 1 FROM case_evidence WHERE case_id = %s", (case_id,)).fetchone()
        if have is not None:
            found, _ = evidence.load_evidence(conn, case_id)
            summaries, total = drafts.load_alert_summaries(conn, case_id)
            same = requests.get(case_id) == prompt.render_user(
                found, summaries, total, prompt_version
            )
            for step, name in ((1, "first_sonnet"), (2, "retry_sonnet")):
                reply = replies.get(f"{name}-{case_id}")
                if reply is None or reply["result_type"] != "succeeded":
                    break
                attempt = client.read_reply(
                    Message.model_validate(reply["message"]),
                    client.CaseContext(system="", user="", evidence=found),
                    prices,
                    model=reply["model"],
                    number=step,
                    latency_ms=0,
                    batch=reply["mode"] == "batch",
                )
                if attempt.status == "pass":
                    passed = same
                    break
        out.append(Candidate(case_id, t["kind"], pattern, passed))
    log(f"candidates: {len(out)}, with a passing saved draft: {sum(c.passed for c in out)}")
    return out


def saved_attempts(conn: Any, case_id: int) -> list[Any]:
    """The production policy's attempts for the case, as stored rows: first Sonnet, then the Sonnet
    retry if the first did not pass."""
    from dataclasses import replace

    from anthropic.types import Message

    from services.agent import client, evidence

    prices = client.load_prices()
    replies = {
        r["custom_id"]: r for r in map(json.loads, (ROOT / REPLIES).read_text().splitlines())
    }
    found, _ = evidence.load_evidence(conn, case_id)
    attempts = []
    for step, name in ((1, "first_sonnet"), (2, "retry_sonnet")):
        reply = replies[f"{name}-{case_id}"]
        attempt = client.read_reply(
            Message.model_validate(reply["message"]),
            client.CaseContext(system="", user="", evidence=found),
            prices,
            model=reply["model"],
            number=step,
            latency_ms=0,
            batch=reply["mode"] == "batch",
        )
        attempts.append(replace(attempt, latency_ms=reply.get("latency_ms")))
        if attempt.status == "pass":
            return attempts
    raise RuntimeError(f"case {case_id}: no passing attempt (should have been filtered)")


# --- seeding --------------------------------------------------------------------------------------


def reviewer_number(reviewer: str, position: int) -> int:
    """Which row of PLAN a reviewer follows: R<k> follows k; a dry-run code follows the first."""
    if reviewer.startswith(DRYRUN_PREFIX):
        return 1
    if reviewer[:1] == "R" and reviewer[1:].isdigit() and 1 <= int(reviewer[1:]) <= 5:
        return int(reviewer[1:])
    return position


def admin_connect(dbname: str) -> Any:
    import os

    import psycopg

    pw = os.environ.get("AML_PG_PASSWORD", "postgres")
    return psycopg.connect(
        host="localhost", port=5432, dbname=dbname, user="postgres", password=pw, autocommit=True
    )


def create_study_database(name: str, *, recreate: bool, force: bool) -> None:
    from psycopg import sql

    with admin_connect("postgres") as conn:
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone()
        if exists and not recreate:
            raise SystemExit(f"database {name} exists: pass --recreate to drop and rebuild it")
        if exists:
            with admin_connect(name) as probe:
                has_decisions = probe.execute("SELECT count(*) FROM decisions").fetchone()[0]
            if has_decisions and not force:
                raise SystemExit(
                    f"{name} holds {has_decisions} decision(s): --recreate would delete a session. "
                    "Export first; pass --i-know-this-deletes-sessions to drop it anyway."
                )
            conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    with admin_connect(name) as conn:
        conn.execute((ROOT / "contracts" / "postgres_schema.sql").read_text())
        conn.execute((ROOT / "contracts" / "study_schema.sql").read_text())


def seed(
    db_name: str,
    reviewers: list[str],
    *,
    recreate: bool,
    force: bool,
    log: Callable[[str], None] = print,
) -> Path:

    from eval.m07_loop import _insert, _rows
    from services.agent import client, drafts
    from services.common import db

    source = db.service_pool(dbname=SOURCE_DB, max_size=1)
    try:
        with source.connection() as conn:
            conn.read_only = True  # the M06 database is evidence: never written
            cands = candidates_from_saved(conn, log)
            sel = select(cands)
            wanted = {*sel.pool, sel.practice_laundering, sel.practice_false_positive}
            rows: dict[int, dict[str, Any]] = {}
            for case_id in sorted(wanted):
                rows[case_id] = {
                    "case": _rows(conn, "SELECT * FROM cases WHERE case_id = %s", (case_id,))[0],
                    "alerts": _rows(
                        conn, "SELECT * FROM alerts WHERE case_id = %s ORDER BY tx_id", (case_id,)
                    ),
                    "evidence": _rows(
                        conn, "SELECT * FROM case_evidence WHERE case_id = %s", (case_id,)
                    )[0],
                    "attempts": saved_attempts(conn, case_id),
                }
    finally:
        source.close()

    truth_by_case = {c["case_id"]: c for c in _read(TRUTH)["cases"]}
    create_study_database(db_name, recreate=recreate, force=force)
    prompt_version = client.AgentConfig.default().prompt_version
    pool = db.service_pool(dbname=db_name, max_size=1)
    plan_facts = []
    try:
        with pool.connection() as conn, conn.transaction():
            for case_id, pool_name in [(c, "study") for c in sel.pool] + [
                (sel.practice_laundering, "practice"),
                (sel.practice_false_positive, "practice"),
            ]:
                t = truth_by_case[case_id]
                conn.execute(
                    "INSERT INTO study_truth (source_case_id, is_laundering, pattern_type, "
                    "origin_bank, pool) VALUES (%s, %s, %s, %s, %s)",
                    (
                        case_id,
                        t["kind"] == "clean",
                        normalize_pattern(t["label"]) if t["kind"] == "clean" else None,
                        t["bank_id"],
                        pool_name,
                    ),
                )
            for k, reviewer in enumerate(reviewers, start=1):
                number = reviewer_number(reviewer, k)
                for a in assignments(reviewer, number, sel):
                    src = rows[a.source_case_id]
                    case = {**src["case"], "bank_id": reviewer, "status": "ready"}
                    case.pop("case_id")
                    case.pop("created_at", None)
                    case.pop("updated_at", None)
                    new_id = _insert_returning(conn, "cases", case, "case_id")
                    for alert in src["alerts"]:
                        row = {k2: v for k2, v in alert.items() if k2 != "created_at"}
                        row.update(case_id=new_id, bank_id=reviewer)
                        _insert(conn, "alerts", row)
                    stored = {k2: v for k2, v in src["evidence"].items() if k2 not in ("built_at",)}
                    stored["case_id"] = new_id
                    _insert(conn, "case_evidence", stored)
                    drafts.store_attempts(conn, new_id, prompt_version, src["attempts"])
                    conn.execute(
                        "INSERT INTO audit_log (case_id, bank_id, actor, action) "
                        "VALUES (%s, %s, 'system:alerts', 'alert_attached'), "
                        "(%s, %s, 'system:agent', 'draft_created')",
                        (new_id, reviewer, new_id, reviewer),
                    )
                    conn.execute(
                        "INSERT INTO study_assignments (bank_id, case_id, source_case_id, mode, "
                        "position, practice) VALUES (%s, %s, %s, %s, %s, %s)",
                        (reviewer, new_id, a.source_case_id, a.mode, a.position, a.practice),
                    )
        plan_facts = [balance_facts(n, sel) for n in (3, 4, 5)]
    finally:
        pool.close()

    setup = {
        "check": "triage study database seeded from saved M06 drafts (no model call)",
        "dataset": DS,
        "config": {
            "rule_version": RULE_VERSION,
            "protocol": PROTOCOL,
            "draft_policy": POLICY,
            "source_db": SOURCE_DB,
            "study_db": db_name,
            "reviewers": reviewers,
            "excluded_cases": sorted(EXCLUDED),
            "first_full_test_day": FIRST_FULL_TEST_DAY,
            "new_api_calls": 0,
            "fallback_used": False,
        },
        "candidates": {
            "eligible_by_kind_and_draft": {
                f"{k}:{'passes' if p else 'does_not_pass'}": n
                for (k, p), n in sorted(Counter((c.kind, c.passed) for c in cands).items())
            },
        },
        "pool": {
            "laundering": [
                {
                    "case": f"S{i + 1:02d}",
                    "source_case_id": c,
                    "pattern": normalize_pattern(truth_by_case[c]["label"]),
                    "rank": rank(c),
                }
                for i, c in enumerate(sel.laundering)
            ],
            "false_positive": [
                {"case": f"S{i + 21:02d}", "source_case_id": c, "rank": rank(c)}
                for i, c in enumerate(sel.false_positive)
            ],
            "practice": [
                {"case": "P1", "source_case_id": sel.practice_laundering},
                {"case": "P2", "source_case_id": sel.practice_false_positive},
            ],
            "quarters": quarters(sel),
        },
        "balance_by_number_of_reviewers": plan_facts,
        **common.provenance(),
    }
    out = ROOT / "results" / "M10" / DS / "study_setup.json"
    if db_name == STUDY_DB:  # a dry-run database writes nothing under results/M10
        common.write_json(out, setup)
    return out


def _insert_returning(conn: Any, table: str, row: dict[str, Any], key: str) -> int:
    from psycopg import sql
    from psycopg.types.json import Jsonb

    values = [Jsonb(v) if isinstance(v, dict | list) else v for v in row.values()]
    return conn.execute(
        sql.SQL("INSERT INTO {} ({}) VALUES ({}) RETURNING {}").format(
            sql.Identifier(table),
            sql.SQL(", ").join(map(sql.Identifier, row)),
            sql.SQL(", ").join(sql.Placeholder() * len(row)),
            sql.Identifier(key),
        ),
        values,
    ).fetchone()[0]


# --- reset ----------------------------------------------------------------------------------------


def reset(db_name: str, reviewer: str) -> dict[str, int]:
    """Clear one reviewer's session: decisions, events, audit rows of decisions, Likert; the cases
    go back to `ready`. Only that reviewer's tenant is touched."""
    from services.common import db

    pool = db.service_pool(dbname=db_name, max_size=1)
    try:
        with pool.connection() as conn, conn.transaction():
            ids = [
                r[0]
                for r in conn.execute(
                    "SELECT case_id FROM cases WHERE bank_id = %s", (reviewer,)
                ).fetchall()
            ]
            if not ids:
                raise SystemExit(f"{db_name} has no cases for reviewer {reviewer}")
            counts = {
                "decisions": conn.execute(
                    "DELETE FROM decisions WHERE case_id = ANY(%s)", (ids,)
                ).rowcount,
                "study_events": conn.execute(
                    "DELETE FROM study_events WHERE case_id = ANY(%s)", (ids,)
                ).rowcount,
                "audit_rows": conn.execute(
                    "DELETE FROM audit_log WHERE case_id = ANY(%s) AND action = 'decision_made'",
                    (ids,),
                ).rowcount,
                "likert": conn.execute(
                    "DELETE FROM study_likert WHERE bank_id = %s", (reviewer,)
                ).rowcount,
                "cases_reopened": conn.execute(
                    "UPDATE cases SET status = 'ready', updated_at = now() "
                    "WHERE case_id = ANY(%s) AND status = 'decided'",
                    (ids,),
                ).rowcount,
            }
    finally:
        pool.close()
    return counts


# --- export and summary ---------------------------------------------------------------------------

CSV_COLUMNS = (
    "reviewer", "case", "practice", "mode", "order", "seconds", "n_view_starts",
    "seconds_from_first_view", "decision", "correct",
    "edit_distance_ratio", "likert_trusted_summary", "likert_graph_helped", "likert_would_use",
)  # fmt: skip

_EXPORT_SQL = """
SELECT a.bank_id AS reviewer, a.source_case_id, a.practice, a.mode, a.position,
       EXTRACT(EPOCH FROM (d.decided_at - d.view_started_at)) AS seconds,
       d.decided_at,
       (SELECT array_agg(e.at ORDER BY e.at) FROM study_events e
         WHERE e.case_id = d.case_id AND e.event = 'view_start') AS view_starts,
       d.decision, d.edit_distance_ratio, t.is_laundering,
       l.trusted_summary, l.graph_helped, l.would_use
FROM decisions d
JOIN study_assignments a ON a.case_id = d.case_id
JOIN study_truth t ON t.source_case_id = a.source_case_id
LEFT JOIN study_likert l ON l.bank_id = a.bank_id
ORDER BY a.bank_id, a.position
"""


def case_codes(db_name: str) -> dict[int, str]:
    """`S01`.. `S40` by the order of `results/M10/hi_small/study_setup.json` (laundering first,
    then false positives), `P1` and `P2` for the practice cases."""
    setup = json.loads((ROOT / "results" / "M10" / DS / "study_setup.json").read_text())
    codes = {r["source_case_id"]: r["case"] for r in setup["pool"]["laundering"]}
    codes |= {r["source_case_id"]: r["case"] for r in setup["pool"]["false_positive"]}
    codes |= {r["source_case_id"]: r["case"] for r in setup["pool"]["practice"]}
    return codes


def view_timing(view_starts: Sequence[datetime], decided_at: datetime) -> tuple[int, float | None]:
    """(`n_view_starts`, `seconds_from_first_view`): how often the case page was opened before the
    decision, and the time from the FIRST open to the decision (Amendment 1). The primary `seconds`
    is from the latest open (the database computes it); a reload or a return from the queue makes
    that one shorter, this one longer. No `view_start` at all gives (0, None)."""
    if not view_starts:
        return 0, None
    return len(view_starts), round((decided_at - min(view_starts)).total_seconds(), 3)


def export_rows(db_name: str, codes: Mapping[int, str]) -> list[dict[str, Any]]:
    from services.common import db

    pool = db.service_pool(dbname=db_name, max_size=1)
    try:
        with pool.connection() as conn:
            raw = conn.execute(_EXPORT_SQL).fetchall()
    finally:
        pool.close()
    out = []
    for (reviewer, source, practice, mode, position, seconds, decided_at, view_starts, decision,
         ratio, laundering, trusted, graph, use) in raw:  # fmt: skip
        n_views, from_first = view_timing(view_starts or [], decided_at)
        correct = (decision == "escalate") == bool(laundering)
        out.append(
            {
                "reviewer": reviewer,
                "case": codes.get(source, f"X{source}"),
                "practice": bool(practice),
                "mode": mode,
                "order": position - 2 if not practice else position,  # study cases are 1..20
                "seconds": None if seconds is None else round(float(seconds), 3),
                "n_view_starts": n_views,
                "seconds_from_first_view": from_first,
                "decision": decision,
                "correct": bool(correct),
                "edit_distance_ratio": None if ratio is None else round(float(ratio), 6),
                "likert_trusted_summary": trusted,
                "likert_graph_helped": graph,
                "likert_would_use": use,
            }
        )
    return out


def write_csv(rows: Sequence[Mapping[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CSV_COLUMNS, lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r[k] is None else r[k]) for k in CSV_COLUMNS})


def read_csv(path: Path) -> list[dict[str, Any]]:
    def num(x: str) -> float | None:
        return float(x) if x != "" else None

    out = []
    with path.open(newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            out.append(
                {
                    **r,
                    "practice": r["practice"] == "True",
                    "correct": r["correct"] == "True",
                    "order": int(r["order"]),
                    "seconds": num(r["seconds"]),
                    "n_view_starts": int(r["n_view_starts"]),
                    "seconds_from_first_view": num(r["seconds_from_first_view"]),
                    "edit_distance_ratio": num(r["edit_distance_ratio"]),
                    "likert_trusted_summary": int(r["likert_trusted_summary"] or 0) or None,
                    "likert_graph_helped": int(r["likert_graph_helped"] or 0) or None,
                    "likert_would_use": int(r["likert_would_use"] or 0) or None,
                }
            )
    return out


def _median(values: Sequence[float]) -> float | None:
    return round(statistics.median(values), 3) if values else None


def summarize(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Medians and counts of the study cases (practice left out). No test statistic."""
    study = [r for r in rows if not r["practice"]]
    reviewers = sorted({r["reviewer"] for r in study})
    modes = ("baseline", "assisted")
    per_reviewer: dict[str, Any] = {}
    for who in reviewers:
        mine = [r for r in study if r["reviewer"] == who]
        per_reviewer[who] = {
            m: {
                "n": sum(1 for r in mine if r["mode"] == m),
                "median_seconds": _median(
                    [r["seconds"] for r in mine if r["mode"] == m and r["seconds"] is not None]
                ),
                "correct": sum(1 for r in mine if r["mode"] == m and r["correct"]),
            }
            for m in modes
        }
    pooled = {
        m: {
            "n": sum(1 for r in study if r["mode"] == m),
            "median_seconds": _median(
                [r["seconds"] for r in study if r["mode"] == m and r["seconds"] is not None]
            ),
            "correct": sum(1 for r in study if r["mode"] == m and r["correct"]),
        }
        for m in modes
    }
    assisted = [
        r for r in study if r["mode"] == "assisted" and r["edit_distance_ratio"] is not None
    ]
    kept = [r for r in assisted if r["edit_distance_ratio"] <= DRAFT_KEPT_RATIO]
    likert: dict[str, Any] = {}
    for key in ("likert_trusted_summary", "likert_graph_helped", "likert_would_use"):
        answers = {r["reviewer"]: r[key] for r in study if r[key] is not None}
        likert[key] = {"n": len(answers), "answers_by_reviewer": dict(sorted(answers.items())),
                       "counts": dict(sorted(Counter(answers.values()).items()))}  # fmt: skip
    timing = {
        m: {
            "n": sum(1 for r in study if r["mode"] == m),
            "decisions_with_n_view_starts_gt_1": sum(
                1 for r in study if r["mode"] == m and r["n_view_starts"] > 1
            ),
            "median_seconds_latest_view": _median(
                [r["seconds"] for r in study if r["mode"] == m and r["seconds"] is not None]
            ),
            "median_seconds_first_view": _median(
                [
                    r["seconds_from_first_view"]
                    for r in study
                    if r["mode"] == m and r["seconds_from_first_view"] is not None
                ]
            ),
        }
        for m in modes
    }
    return {
        "n_reviewers": len(reviewers),
        "reviewers": reviewers,
        "n_decisions_study_cases": len(study),
        "n_practice_decisions_excluded": len(rows) - len(study),
        "pooled": pooled,
        "per_reviewer": per_reviewer,
        "assisted_draft_kept": {
            "definition": f"edit_distance_ratio <= {DRAFT_KEPT_RATIO} (no edit counts as 0)",
            "kept": len(kept),
            "of": len(assisted),
        },
        "likert": likert,
        "timing": {
            "primary_rule": "decided_at minus the LATEST view_start (the `pooled` figures above)",
            "secondary_rule": "decided_at minus the FIRST view_start (Amendment 1)",
            "note": "a reload or a return to the queue shortens the primary time and lengthens "
            "the secondary one; the more re-opened decisions, the less either is the true time",
            "pooled": timing,
        },
        "analysis": "descriptive only: medians and counts with their n; no test statistic",
    }


def protocol_commit() -> dict[str, Any]:
    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=ROOT, capture_output=True, text=True, check=True
        ).stdout.strip()

    amendments = {}
    for key, heading in AMENDMENTS.items():
        # the commit that first added the heading
        shas = git("log", "--format=%H", "-S" + heading, "--", PROTOCOL).split()
        if shas:
            amendments[key] = {
                "sha": shas[-1],
                "committed_at": git("log", "-1", "--format=%cI", shas[-1]),
            }
    return {
        "sha": git("log", "-1", "--format=%H", "--", PROTOCOL),
        "committed_at": git("log", "-1", "--format=%cI", "--", PROTOCOL),
        "original_sha": git("rev-parse", ORIGINAL_PROTOCOL),
        "amendments": amendments,
    }


def first_real_event(db_name: str) -> datetime | None:
    from services.common import db

    pool = db.service_pool(dbname=db_name, max_size=1)
    try:
        with pool.connection() as conn:
            return conn.execute(
                "SELECT min(e.at) FROM study_events e JOIN cases c ON c.case_id = e.case_id "
                "WHERE c.bank_id NOT LIKE %s",
                (DRYRUN_PREFIX + "%",),
            ).fetchone()[0]
    finally:
        pool.close()


# --- command line ---------------------------------------------------------------------------------


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("seed")
    s.add_argument(
        "--reviewers", required=True, help="3, 4 or 5 (R1..), or names such as R0-dryrun"
    )
    s.add_argument("--db", default=STUDY_DB)
    s.add_argument("--recreate", action="store_true")
    s.add_argument("--i-know-this-deletes-sessions", action="store_true", dest="force")
    r = sub.add_parser("reset")
    r.add_argument("--reviewer", required=True)
    r.add_argument("--db", default=STUDY_DB)
    e = sub.add_parser("export")
    e.add_argument("--db", default=STUDY_DB)
    e.add_argument("--out", type=Path, default=ROOT / "results" / "M10" / "triage_raw.csv")
    m = sub.add_parser("summary")
    m.add_argument("--db", default=STUDY_DB)
    m.add_argument("--csv", type=Path, default=ROOT / "results" / "M10" / "triage_raw.csv")
    m.add_argument("--out", type=Path, default=ROOT / "results" / "M10" / "triage_summary.json")
    args = p.parse_args(argv)

    if args.cmd == "seed":
        who = (
            [f"R{k}" for k in range(1, int(args.reviewers) + 1)]
            if args.reviewers.isdigit()
            else args.reviewers.split(",")
        )
        if args.reviewers.isdigit() and not 3 <= int(args.reviewers) <= 5:
            p.error("--reviewers is 3, 4 or 5 (or explicit names)")
        out = seed(args.db, who, recreate=args.recreate, force=args.force)
        print(f"seeded {args.db} for {who}; setup -> {out}")
    elif args.cmd == "reset":
        print(f"reset {args.reviewer} in {args.db}: {reset(args.db, args.reviewer)}")
    elif args.cmd == "export":
        rows = export_rows(args.db, case_codes(args.db))
        write_csv(rows, args.out)
        print(f"{len(rows)} decisions -> {args.out}")
    else:
        rows = read_csv(args.csv)
        proto = protocol_commit()
        first = first_real_event(args.db)
        csv_name = str(args.csv.relative_to(ROOT) if args.csv.is_relative_to(ROOT) else args.csv)
        doc = {
            "check": "M10 triage study summary (T9, T8b): descriptive, n stated, no p-values",
            "dataset": DS,
            "config": {
                "csv": csv_name,
                "csv_sha256": hashlib.sha256(args.csv.read_bytes()).hexdigest(),
                "draft_kept_ratio": DRAFT_KEPT_RATIO,
                "rule_version": RULE_VERSION,
                "draft_policy": POLICY,
                "study_db": args.db,
            },
            "protocol": {
                "file": PROTOCOL,
                "commit_sha": proto["sha"],
                "committed_at": proto["committed_at"],
                "original_commit_sha": proto["original_sha"],
                "amendments": proto["amendments"],
                "first_real_event_at": None if first is None else first.isoformat(),
                "committed_before_first_real_event": (
                    None if first is None
                    else datetime.fromisoformat(proto["committed_at"]) < first
                ),
            },
            **summarize(rows),
            **common.provenance(),
        }  # fmt: skip
        args.out.parent.mkdir(parents=True, exist_ok=True)
        common.write_json(args.out, doc)
        n, d = doc["n_reviewers"], doc["n_decisions_study_cases"]
        print(f"n reviewers {n}, decisions {d} -> {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
