#!/usr/bin/env python3
"""Extract every public claim of stream-aml V1 from the result files that docs/results.md links.

Run it isolated, from anywhere:

    python3 -I planning/v2/tools/claims_extract.py            # text report
    python3 -I planning/v2/tools/claims_extract.py --json     # machine-readable
    python3 -I planning/v2/tools/claims_extract.py --markdown # the table rows of docs/CLAIMS.md
    python3 -I planning/v2/tools/claims_extract.py --ledger   # the whole of docs/CLAIMS.md
    python3 -I planning/v2/tools/claims_extract.py --check    # only the differences, exit 1 if any

For each claim it prints id, value, numerator, denominator, condition and source path, taken from the
JSON files under results/ (standard library only; reads no file under data/). Where a figure can be
recomputed from raw counts in the file (a ratio, a rate, an F1), it is recomputed and compared with the
stored value and with the text printed in docs/results.md. A source that does not exist is reported as
"source not found". Nothing here estimates a number: a value that is not in a file is reported as
"not in results/" with the place it does come from, if there is one.

Differences it can find, and reports under "differences":
  * a recomputed value that is not the stored one;
  * a string the docs print that is not what the file says;
  * a figure printed without the label it needs (an all-test value on a page whose rule is "tail-free").
"""

# ruff: noqa: E501  (claim wording is long prose; wrapping it would hurt more than it helps)
from __future__ import annotations

import json
import re
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
NOT_FOUND = "source not found"
NOT_IN_RESULTS = "not in results/"


# --------------------------------------------------------------------------- formatting helpers
def n(x: int | float) -> str:
    return f"{int(x):,}"


def d3(x: float) -> str:
    return f"{x:.3f}"


def pct(x: float, places: int = 1) -> str:
    return f"{100 * x:.{places}f}%"


def ratio(a: float, b: float) -> float:
    return a / b if b else float("nan")


def f1_from(tp: int, fp: int, fn: int) -> float:
    return 2 * tp / (2 * tp + fp + fn)


# --------------------------------------------------------------------------- loading
class Store:
    """Loads result files once; a missing or unreadable file is None, never an exception."""

    def __init__(self, root: Path):
        self.root = root
        self._cache: dict[str, Any] = {}
        self.docs_text = self._read("docs/results.md")
        self.readme_text = self._read("README.md")

    def _read(self, rel: str) -> str:
        p = self.root / rel
        return p.read_text(encoding="utf-8") if p.is_file() else ""

    def json(self, rel: str) -> Any | None:
        if rel not in self._cache:
            p = self.root / rel
            try:
                self._cache[rel] = (
                    json.loads(p.read_text(encoding="utf-8")) if p.is_file() else None
                )
            except (OSError, ValueError):
                self._cache[rel] = None
        return self._cache[rel]

    def text(self, rel: str) -> str | None:
        p = self.root / rel
        return p.read_text(encoding="utf-8") if p.is_file() else None

    def doc_line(self, starts_with: str) -> str:
        """The docs/results.md table row (or README row) that starts with this text."""
        for line in (self.docs_text + "\n" + self.readme_text).splitlines():
            if line.startswith(starts_with):
                return line
        return ""

    def linked_json(self) -> list[str]:
        """The JSON files docs/results.md links (the set this tool is allowed to read)."""
        found = re.findall(r"\(\.\./(results/[^)\s]+\.json)\)", self.docs_text)
        return sorted(set(found))


# --------------------------------------------------------------------------- a claim
class Claim:
    def __init__(self, cid: str, topic: str, text: str, sources: list[str]):
        self.id = cid
        self.topic = topic
        self.text = text
        self.sources = sources
        self.value = ""
        self.numerator = ""
        self.denominator = ""
        self.condition = ""
        self.date = ""
        self.git = ""
        self.recomputed: list[dict[str, Any]] = []  # {what, recomputed, stored, same}
        self.published: list[dict[str, Any]] = []  # {text, found}
        self.differences: list[str] = []
        self.notes: list[str] = []
        self.missing: list[str] = []
        self.gaps: list[str] = []  # parts of the claim no results/ file holds
        self.status = ""  # keep / reword / retire (a proposal)
        self.proposed = ""

    # -- helpers used by the extractors
    def recompute(self, what: str, recomputed: Any, stored: Any, tol: float = 1e-9) -> None:
        if isinstance(recomputed, float) or isinstance(stored, float):
            same = stored is not None and abs(float(recomputed) - float(stored)) <= tol * max(
                1.0, abs(float(stored))
            )
        else:
            same = recomputed == stored
        self.recomputed.append(
            {"what": what, "recomputed": recomputed, "stored": stored, "same": same}
        )
        if not same:
            self.differences.append(f"{what}: recomputed {recomputed} but the file stores {stored}")

    def printed(self, store: Store, text: str, where: str = "docs") -> None:
        hay = store.docs_text if where == "docs" else store.readme_text
        found = text in hay
        self.published.append(
            {
                "text": text,
                "found": found,
                "in": "docs/results.md" if where == "docs" else "README.md",
            }
        )
        if not found:
            self.differences.append(
                f"printed text not found in {'docs/results.md' if where == 'docs' else 'README.md'}: {text!r}"
            )

    def provenance(self, data: Any) -> None:
        if isinstance(data, dict):
            self.date = str(data.get("timestamp", "")) or self.date
            sha = str(data.get("git_sha", ""))[:10]
            dirty = data.get("git_dirty")
            self.git = sha + (" (git_dirty=true)" if dirty else "")
            if dirty:
                self.notes.append(f"the file records git_dirty=true at the time of the run ({sha})")

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "topic": self.topic,
            "claim": self.text,
            "value": self.value,
            "numerator": self.numerator,
            "denominator": self.denominator,
            "condition": self.condition,
            "source": self.sources,
            "date": self.date,
            "git": self.git,
            "recomputed": "y" if self.recomputed else "n",
            "recomputed_checks": self.recomputed,
            "printed_in_docs": self.published,
            "differences": self.differences,
            "notes": self.notes,
            "missing": self.missing,
            "gaps": self.gaps,
            "status": self.status,
            "proposed_wording": self.proposed,
        }


Extractor = Callable[[Store, Claim], None]
REGISTRY: list[tuple[Claim, Extractor]] = []


def claim(cid: str, topic: str, text: str, sources: list[str], status: str, proposed: str):
    def deco(fn: Extractor) -> Extractor:
        c = Claim(cid, topic, text, sources)
        c.status, c.proposed = status, proposed
        REGISTRY.append((c, fn))
        return fn

    return deco


def load(store: Store, c: Claim, rel: str) -> Any | None:
    data = store.json(rel)
    if data is None:
        c.missing.append(rel)
    return data


# =========================================================================== LATENCY
@claim(
    "LAT-1",
    "Latency headline",
    "Ingest to alert p50 2.2 s, p99 10.3 s (exactly-once, 1 s checkpoints); the 2 s p99 target not met",
    ["results/M05/hi_small/latency_matrix.json"],
    "reword",
    "Median ingest-to-alert latency was 2.2 s when the replayer fed 3,600 messages a second from a "
    "historical file, so many event-minutes passed per wall-clock second. The job releases a record only "
    "after a 120 s event-time watermark passes it (a code default), so by construction it cannot alert "
    "faster than that bound at real-time speed; that has not been measured at 1x (P2-B03 measures it). "
    "This is a replay figure on one laptop, not a real-time latency.",
)
def lat1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    cells = {x["label"]: x for x in d["cells"]}
    a, b = cells["eos-1s-0.9x"], cells["eos-5s-0.9x"]
    sa, sb = a["latency"]["steady"], b["latency"]["steady"]
    p50a, p99a = sa["end_to_end"]["p50"], sa["end_to_end"]["p99"]
    p50b, p99b = sb["end_to_end"]["p50"], sb["end_to_end"]["p99"]
    c.value = (
        f"EOS 1 s checkpoints: p50 {p50a / 1000:.2f} s, p99 {p99a / 1000:.2f} s; "
        f"EOS 5 s: p50 {p50b / 1000:.2f} s, p99 {p99b / 1000:.2f} s (steady-state alerts)"
    )
    c.numerator = f"{sa['alerts']} steady-state alerts measured (EOS 1 s cell; whole run {a['latency']['all_alerts']['alerts']})"
    c.denominator = "no denominator: a percentile of per-alert latencies"
    best99 = min(x["latency"]["steady"]["end_to_end"]["p99"] for x in d["cells"])
    rate = a["rate"]
    c.condition = (
        f"rate-paced replay at {rate:,} msg/s offered ({a['replay']['achieved_msgs_per_s']:,} achieved) over "
        f"{n(a['messages'])} messages of HI-Small, one laptop, EOS, 1 s checkpoints, a cold start "
        f"('{a['volume_note']}'); best p99 over all {len(d['cells'])} cells {best99 / 1000:.2f} s"
    )
    jc = (
        store.text("stream/flink-features/src/main/java/com/streamaml/features/JobConfig.java")
        or ""
    )
    m = re.search(r'getOrDefault\("ooo-ms",\s*"(\d+)"\)', jc)
    ooo = f"{int(m.group(1)) / 1000:.0f} s" if m else NOT_FOUND
    c.condition += (
        f". Watermark bound (out-of-orderness): {ooo}, a code default in JobConfig.java "
        f"(`ooo-ms`), not a results/ value. Replay speed as a multiple of real time: {NOT_IN_RESULTS}; "
        "the rate in messages per second is stored, the multiple is derived in "
        "planning/v2/V1_EVIDENCE_AUDIT.md section 5.5 (about 386x) and is not a stored measurement"
    )
    c.gaps += [
        "replay speed as a multiple of real time",
        "watermark bound as a results value (a code default, JobConfig.java)",
    ]
    c.notes.append(
        "per-alert latencies are not stored, so the percentiles cannot be recomputed from the file"
    )
    c.notes.append(
        "this is not a real-time figure: it depends on the replay speed, and a 120 s event-time bound sets a "
        "floor of minutes at 1x (audit finding F1, derived from code semantics)"
    )
    c.printed(store, f"p50 {p50a / 1000:.2f} s, p99 {p99a / 1000:.2f} s")
    c.printed(store, f"p50 {p50b / 1000:.2f} s, p99 {p99b / 1000:.2f} s")
    c.printed(store, f"best p99 over all cells {best99 / 1000:.2f} s")
    # the README's latency line says "one laptop" and "2.2 s", with no replay speed
    row = store.doc_line("| **Real-time latency")
    if row and "replay" not in row.lower():
        c.differences.append(
            "README headline row 'Real-time latency (one laptop)' states p50 2.2 s without the replay "
            "condition (message rate, replay of a file, 120 s watermark bound)"
        )


# =========================================================================== PARITY
@claim(
    "PAR-1",
    "Parity",
    "100.0% of 5,078,345 rows bit-for-bit equal between Spark and Flink; 0 missing, 0 extra, 0 duplicate; 85 features",
    ["results/M04/hi_small/parity.json"],
    "keep",
    "Spark and Flink produced bit-for-bit identical values for all 85 features on all 5,078,345 HI-Small "
    "transactions in one bounded, exactly-once run (5 s checkpoints, no fault injected).",
)
def par1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    cmp = d["comparison"]
    eq, tot = cmp["rows_fully_equal"], cmp["rows_compared"]
    c.value = f"{cmp['pct_rows_fully_equal']}% of rows equal"
    c.numerator, c.denominator = n(eq), n(tot)
    c.condition = (
        f"HI-Small {d['range']['from']} to {d['range']['to']}, bounded run, {d['config']['mode'].upper()}, "
        f"{d['config']['checkpoint']} checkpoints, {d['config']['n_features']} features, no fault injected; "
        f"missing {cmp['missing_in_flink']['count']}, extra {cmp['extra_in_flink']['count']}, "
        f"duplicate rows {cmp['duplicate_rows_in_flink']}; job checkpoints {d['job']['checkpoints']['completed']} completed, "
        f"{d['job']['checkpoints']['failed']} failed"
    )
    c.recompute("percent rows fully equal", 100.0 * eq / tot, cmp["pct_rows_fully_equal"])
    c.recompute("rows compared = rows in range", tot, d["range"]["rows"])
    c.printed(store, f"100.0% of {n(tot)} rows bit-for-bit equal")


# =========================================================================== EXACTLY-ONCE
@claim(
    "EO-1",
    "Exactly-once restarts",
    "Exactly-once passed 5/5 kill-and-restart runs: 0 lost, 0 duplicate output rows",
    ["results/M04/hi_small/restart.json"],
    "reword",
    "In 5 of 5 runs where the harness killed the Flink job once and restarted it, the feature output of a "
    "1,869,370-row HI-Small slice had no missing and no duplicate rows and equalled the unkilled baseline. "
    "One job, one kill per run, a local Docker cluster.",
)
def eo1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    eos = [r for r in d["runs"] if r["mode"] == "eos"]
    ok = [
        r
        for r in eos
        if r["exactly_once"]["exactly_once"]
        and r["exactly_once"]["missing"] == 0
        and r["exactly_once"]["duplicates"] == 0
        and r["verdict"]["values_equal_to_baseline"]
    ]
    s = d["summary"]
    c.value = f"{len(ok)} of {len(eos)} exactly-once runs passed"
    c.numerator, c.denominator = f"{len(ok)} runs passed", f"{len(eos)} runs"
    exp = eos[0]["exactly_once"]["expected"]
    c.condition = (
        f"a 'fault' here is one harness kill of the Flink job during a bounded run, then a restart "
        f"(planned kill at {d['kill_window_fraction_of_baseline'][0]:.0%}-{d['kill_window_fraction_of_baseline'][1]:.0%} "
        f"of the baseline duration); HI-Small slice {d['range']['from']} to {d['range']['to']}, {n(exp)} expected rows, "
        f"{d['config']['checkpoint']} checkpoints; kills at {[r['planned_kill_s'] for r in eos]} s"
    )
    c.recompute("eos runs passed", len(ok), s["eos_passed"])
    c.recompute("eos runs", len(eos), s["eos_runs"])
    c.printed(store, f"EOS passed {len(ok)}/{len(eos)} kill-and-restart runs")


@claim(
    "EO-2",
    "Fault runs",
    "20/20 fault-injection runs: 0 lost alerts, 0 extra alerts, 0 duplicate cases",
    ["results/M08/summary.json"],
    "reword",
    "In 20 of 20 local runs, four process faults per run (kills of the scorer, the alert service, a connector "
    "or a Flink TaskManager, or a broker restart) during one replayed day at 600x, the alerts and cases "
    "equalled a no-fault reference run: 0 lost, 0 extra, 0 duplicate cases, 0 score mismatches. Up to 408 "
    "duplicate records were produced upstream in a run; none became a case.",
)
def eo2(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    runs = d["per_run"]
    passed = sum(1 for r in runs if r["passed"])
    mx = {
        k: max(r[k] for r in runs)
        for k in ("lost", "extra", "dup_cases", "score_mismatches", "duplicates_produced")
    }
    kinds = sorted({f for r in runs for f in r["faults_during_replay"]})
    c.value = (
        f"{passed}/{len(runs)} runs passed; max over runs: lost {mx['lost']}, extra {mx['extra']}, "
        f"duplicate cases {mx['dup_cases']}, score mismatches {mx['score_mismatches']}"
    )
    c.numerator, c.denominator = f"{passed} runs passed", f"{len(runs)} runs"
    c.condition = (
        f"a 'fault' is a process kill or restart: {', '.join(kinds)}; "
        f"{d['numbers']['faults_fired']['median']:.0f} faults fired per run (median); one replayed HI-Small day, "
        f"results compared with a no-fault golden run; upstream duplicate records produced up to "
        f"{mx['duplicates_produced']:.0f} in a run, none became a case; local Docker, 300 s windows at 600x speed"
    )
    r1 = store.json("results/M08/run_1/reconcile.json")
    if r1 and not c.date:
        c.date = "no timestamp in summary.json; run_1/reconcile.json " + str(
            r1.get("timestamp", "")
        )
    c.recompute("runs passed", passed, d["runs_passed"])
    c.recompute("runs", len(runs), d["runs"])
    c.printed(store, "20/20 runs passed: lost 0, extra 0, duplicate cases 0, score mismatches 0")
    c.printed(store, "up to 408 in a run", "docs")
    if d.get("git_dirty") is None:
        pass
    r1 = store.json("results/M08/run_1/reconcile.json")
    if r1 and r1.get("git_dirty"):
        c.notes.append("run_1/reconcile.json records git_dirty=true")


# =========================================================================== UNACCOUNTED RECORDS
@claim(
    "UNACC-1",
    "Unaccounted records (EKS)",
    "Records that entered tx.canonical on EKS and have no score",
    ["results/M14/eks_session.json", "results/M14/eks_throughput.json"],
    "reword",
    "On EKS, 983 of 120,000 records in the parity replay and 398 of 945,000 in the throughput steps have no "
    "score; the first count equals the local reference, and neither is accounted for per record. There is no "
    "conservation check that explains every input record.",
)
def unacc1(store: Store, c: Claim) -> None:
    s = load(store, c, c.sources[0])
    t = load(store, c, c.sources[1])
    if s is None and t is None:
        c.value = NOT_FOUND
        return
    parts = []
    if s:
        c.provenance(s)
        canon = s["comparison"]["rows"]["canonical"]["got"]
        scores = s["comparison"]["rows"]["scores"]["got"]
        local = s["comparison"]["rows"]["scores"]["expected"]
        parts.append(
            f"parity replay: {n(canon - scores)} of {n(canon)} canonical records have no score "
            f"(local reference also {n(local)} scores)"
        )
        c.recompute("records without a score, parity replay", canon - scores, 120000 - 119017)
        c.numerator = f"{n(canon - scores)} (derived: canonical minus scores)"
        c.denominator = f"{n(canon)} canonical records"
        c.printed(store, f"{n(canon)} tx.canonical records, {n(scores)} scores")
    if t:
        b = t["verification_after_the_run"]["broker_after_the_run"]
        sent, grew = b["records_sent_by_the_three_replays"], b["tx.scores_grew_by"]
        parts.append(
            f"throughput steps: {n(b['scores_short_of_sent'])} of {n(sent)} sent have no score"
        )
        c.recompute(
            "scores short of sent, throughput steps", sent - grew, b["scores_short_of_sent"]
        )
        c.numerator += f"; {n(b['scores_short_of_sent'])} (stored)"
        c.denominator += f"; {n(sent)} sent"
        c.printed(store, "the scorer's committed lag peaked at 186,308")
    c.value = "; ".join(parts)
    c.condition = (
        "EKS, min12 node profile, 3 banks, replay at 3,000 msg/s (parity) and 1,500/3,000/6,000 msg/s (throughput); "
        "the stored counts are equal to the local run, so this is not a regression, but no per-record "
        "accounting explains the gap (V1 attributes it to rows behind the watermark at the end of an unbounded "
        "run; that was not shown for the 398)"
    )
    c.notes.append(
        "the 983 and 398 are differences of stored counts, not a stored field, except scores_short_of_sent"
    )


@claim(
    "UNACC-2",
    "Unaccounted records (at-least-once)",
    "First at-least-once run: 75,593 duplicates and 311,528 missing rows; rerun 21,303 duplicates, 0 missing",
    [
        "results/M04/hi_small/restart.json",
        "results/M04/hi_small/restart_alo_rerun.json",
        "results/M04/hi_small/d58_probe.json",
    ],
    "reword",
    "With at-least-once delivery and a kill, one run lost 311,528 of 1,869,370 output rows (16.7%, which is "
    "two of the twelve output partitions) and duplicated 75,593; a rerun lost none and duplicated 21,303. The "
    "cause of the loss is open (decision D58). Exactly-once is the only mode the claims rest on.",
)
def unacc2(store: Store, c: Claim) -> None:
    r = load(store, c, c.sources[0])
    rr = load(store, c, c.sources[1])
    dp = load(store, c, c.sources[2])
    if r is None:
        c.value = NOT_FOUND
        return
    c.provenance(r)
    alo = next(x for x in r["runs"] if x["mode"] == "alo")["exactly_once"]
    miss, exp, dup = alo["missing"], alo["expected"], alo["duplicates"]
    c.value = f"{n(miss)} missing ({pct(miss / exp, 3)}) and {n(dup)} duplicated of {n(exp)} expected rows"
    c.numerator, c.denominator = f"{n(miss)} missing rows", f"{n(exp)} expected rows"
    c.gaps.append("the partition alignment of the lost rows ('two of twelve partitions')")
    c.recompute("missing = expected - distinct seen", exp - alo["distinct_seen"], miss)
    c.notes.append(f"missing share {100 * miss / exp:.3f}% against 2/12 = {100 * 2 / 12:.3f}%")
    c.printed(store, f"first run {n(dup)} duplicates and {n(miss)} missing rows")
    extra = ""
    if rr:
        rerun = rr["runs"][0]["exactly_once"]
        extra = f"; rerun {n(rerun['duplicates'])} duplicates, {n(rerun['missing'])} missing"
        c.printed(
            store, f"rerun {n(rerun['duplicates'])} duplicates, {n(rerun['missing'])} missing"
        )
    if dp:
        f = dp["finding"]
        extra += (
            f"; the no-kill at-least-once run had {f['alo_missing_without_kill']} missing, "
            f"{f['alo_duplicates_without_kill']} duplicated (the loss needs the kill)"
        )
    c.condition = (
        "at-least-once mode, one Flink job kill, HI-Small 2022-09-01 to 09-03, 12 output partitions in the scratch "
        "topic"
        + extra
        + ". 'Two partitions': the stored result has only the missing-row count; the "
        "partition alignment is derived in planning/v2/evidence/d58_partition_alignment.py and is "
        f"{NOT_IN_RESULTS}"
    )


# =========================================================================== RLS
@claim(
    "RLS-1",
    "Row-level security",
    "Row-level security: 20/20 negative controls caught; 32/32 checks passed (Postgres 17.12)",
    ["results/M07/hi_small/isolation.json"],
    "reword",
    "32 of 32 Postgres checks pass, and 20 of 20 deliberately broken variants are caught (a test that fails "
    "when row-level security is weakened). Scope: the Postgres tables only. The V1 audit (section 5.4, not a "
    "results file) records that the API takes the tenant from an unauthenticated header and that features and "
    "the evidence assembled for a draft are not tenant-scoped.",
)
def rls1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    nc = d["negative_controls"]
    caught = sum(1 for v in nc.values() if v["caught"])
    c.value = f"{d['checks_reported_passed']}/{d['checks_in_file']} checks passed; {caught}/{len(nc)} negative controls caught"
    c.numerator = f"{d['checks_reported_passed']} checks passed; {caught} controls caught"
    c.denominator = f"{d['checks_in_file']} checks; {len(nc)} controls"
    c.condition = (
        f"Postgres {d['postgres_version']}; the 20 controls break row-level security on cases, grants on the outbox, audit and approval and "
        "decision tables; not features, scores or evidence assembly (audit section 5.4)"
    )
    c.recompute("negative controls caught = controls in file", caught, len(nc))
    c.recompute(
        "checks passed equals checks in file", d["checks_reported_passed"], d["checks_in_file"]
    )
    c.printed(store, "20/20 negative controls caught; 32/32 checks passed")


# =========================================================================== ONBOARDING
@claim(
    "ONB-1",
    "Onboarding (Bank C): config only",
    "A third bank's new format onboarded with 4 config files and 0 code changes",
    ["results/M10/onboarding_config_only.json"],
    "reword",
    "The commit that added Bank C touched 4 configuration files and no code files (plus 3 results files). It "
    "was a guided walkthrough by the author, not timed, and the format was written by the same author.",
)
def onb1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    f = d["files"]
    c.value = f"{len(f['config'])} config files, {len(f['code'])} code files, {len(f['results'])} results files"
    c.numerator, c.denominator = (
        f"{len(f['code'])} code files",
        f"{len(f['config']) + len(f['code']) + len(f['results'])} files changed",
    )
    c.condition = f"one commit ({d['commit'][:7]}); classification by file type; the bank format was written by the author; not timed"
    c.recompute("config files", len(f["config"]), d["config_files"])
    c.recompute("code files", len(f["code"]), d["code_files"])
    c.printed(store, "4 config files and 0 code changes")


@claim(
    "ONB-2",
    "Onboarding (Bank C): mapping assistant",
    "claude-sonnet-5-5 passed onboard-check in 1 round; correct on 11/15 fields; wrong in all 1,000 records on four fields",
    ["results/M10/mapping_assistant_C.json"],
    "keep",
    "On Bank C's 1,000-row sample the proposed mapping parsed every record (0 in the dead-letter queue, 100% "
    "field coverage) and still got four fields wrong in every record (sender_account, receiver_account, "
    "sender_key, receiver_key); only comparison with the owner's YAML found it. Parse coverage is not correctness.",
)
def onb2(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    last = d["rounds"][-1]
    cov = last["coverage"]
    beh = d["vs_real_yaml"]["final_proposal"]["behavioral"]
    wrong = sorted(k for k, v in beh["per_field_equal_records"].items() if v == 0)
    right = beh["fields_all_equal"]
    total = d["vs_real_yaml"]["final_proposal"]["canonical_fields"]
    rows = d["rows_in_sample_file"]
    c.value = (
        f"parse coverage {min(cov.values()):.0f}% on every field, {last['dlq']['count']} dead-lettered of {n(rows)}; "
        f"{right}/{total} fields right; wrong in all {n(beh['records'])} records: {', '.join(wrong)}"
    )
    c.numerator = (
        f"{beh['records_with_every_field_equal']} records fully correct; {right} fields right"
    )
    c.denominator = f"{n(beh['records'])} records; {total} canonical fields"
    c.condition = (
        f"{d['model']}, effort {d['effort']}, {d['rounds_used']} round, 50 sampled rows sent, dry run on the full "
        f"sample file ({n(rows)} rows); scored against the owner's YAML; cost ${d['total_usd']:.4f}"
    )
    c.recompute("fields wrong in every record", len(wrong), total - right)
    c.recompute(
        "records fully correct <= fewest records right on any field",
        min(beh["per_field_equal_records"].values()),
        beh["records_with_every_field_equal"],
    )
    c.printed(
        store,
        "wrong in all 1,000 records: receiver_account, receiver_key, sender_account, sender_key",
    )


@claim(
    "ONB-3",
    "Onboarding (Bank C): time",
    "Bank C onboarding time (minutes): not measured (guided walkthrough, D98)",
    [],
    "keep",
    "Keep 'not measured'. Do not state a time for onboarding a bank until B08 times an independent author.",
)
def onb3(store: Store, c: Claim) -> None:
    c.value = NOT_FOUND
    c.condition = "docs/results.md row 'Bank C onboarding time (minutes)' says 'none stored'; the walkthrough was guided and untimed"
    row = store.doc_line("| Bank C onboarding time")
    if row:
        c.recompute("the docs row says not measured", "not measured" in row, True)


# =========================================================================== DETECTION
@claim(
    "DET-1",
    "Detection (headline, HI-Large)",
    "At the rules' alert volume (8,579 alerts): 7.1x the laundering caught (8,389 vs 1,184), 97% fewer false positives (190 vs 7,395)",
    ["results/M13/hi_large/cross_eval.json"],
    "retire",
    "RETIRE as a headline. If kept, label it: 'ranking comparison: the model's threshold was set on the test rows "
    "so that it raises as many alerts as the author's own rules baseline R5 (8,579); 8,389 of 8,579 are laundering "
    "vs 1,184 of 8,579; not a deployable operating point'. Lead with the validation-chosen figures (DET-3, DET-4).",
)
def det1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    t = d["T"]["test_without_tail"]
    m = t["at_rules_alert_volume"]["at_matched_alerts"]
    r = t["rules_baseline_R5"]
    lab = t["at_rules_alert_volume"]["label"]
    tp_ratio = m["tp"] / r["tp"]
    fp_red = 1 - m["fp"] / r["fp"]
    c.value = f"{tp_ratio:.1f}x the laundering caught; {pct(fp_red, 0)} fewer false positives"
    c.numerator = f"{n(m['tp'])} true positives (model), {n(m['fp'])} false positives (model)"
    c.denominator = f"{n(r['tp'])} true positives (rules R5), {n(r['fp'])} false positives (rules R5), at {n(m['alerts'])} vs {n(r['alerts'])} alerts"
    c.condition = (
        f"{lab}; tail-free test, {n(t['rows'])} HI-Large rows; the baseline is the author's own rules R5; "
        "the threshold is chosen using the test labels (an alert count matched on the test rows)"
    )
    c.recompute("true-positive ratio", tp_ratio, t["at_rules_alert_volume"]["tp_ratio"])
    c.recompute("false-positive reduction", fp_red, t["at_rules_alert_volume"]["fp_reduction"])
    c.recompute("model alerts = tp + fp", m["tp"] + m["fp"], m["alerts"])
    c.printed(store, f"{tp_ratio:.1f}x the laundering caught, {pct(fp_red, 0)} fewer FPs")
    c.printed(store, "7.1×", "readme")


@claim(
    "DET-2",
    "Detection (HI-Small, same method)",
    "At the rules' alert volume (~23/day): 6.4x the laundering caught, 97% fewer false positives (HI-Small)",
    ["results/M02/hi_small/matched_recall.json"],
    "retire",
    "RETIRE from docs/results.md as written: the row's numbers are the all-test slice (it includes the sparse "
    "final days) with a threshold matched on the test rows, and neither is stated. Label both, or replace by DET-3.",
)
def det2(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    s = d["slices"]["all_test"]["at_matched_alerts"]
    bl = d["primary_validation_matched"]["all_test"]["baseline"]
    tp_ratio = s["tp"] / bl["tp"]
    fp_red = 1 - s["fp"] / bl["fp"]
    c.value = f"{tp_ratio:.1f}x the laundering caught; {pct(fp_red, 0)} fewer false positives"
    c.numerator = f"{s['tp']} TP, {s['fp']} FP (model, {s['alerts']} alerts)"
    c.denominator = f"{bl['tp']} TP, {bl['fp']} FP (rules R5, {bl['alerts']} alerts)"
    c.condition = (
        "slice 'all_test' (includes the sparse final days, D36), threshold set on the test rows by matching "
        f"the rules' alert count ({d['slices']['all_test']['at_matched_alerts']['alerts_per_day']:.1f} alerts/day)"
    )
    npos = d["primary_validation_matched"]["all_test"]["n_positive"]
    c.recompute("model recall from tp / positives", s["tp"] / npos, s["recall"])
    c.recompute("rules recall from tp / positives", bl["tp"] / npos, bl["recall"])
    c.recompute("model alerts = tp + fp", s["tp"] + s["fp"], s["alerts"])
    c.printed(
        store,
        "model 249 TP / 7 FP of 256 alerts vs rules 39 TP / 218 FP of 257; 6.4x the laundering caught, 97% fewer FPs",
    )
    row = store.doc_line("| At the rules' alert volume: laundering caught")
    if row and "all-test" not in row:
        c.differences.append(
            "docs/results.md row 'At the rules' alert volume: laundering caught, false positives' prints the "
            "all-test slice (249 TP / 7 FP of 256) without the 'all-test' label that the page's own rule requires"
        )
    wt = d["primary_validation_matched"].get("without_tail")
    if wt:
        c.notes.append(
            "the same method on the tail-free slice is not what the row prints; the file has it under "
            "primary_validation_matched.without_tail only for the validation-chosen threshold"
        )


@claim(
    "DET-3",
    "Detection (validation-chosen threshold, HI-Small)",
    "Threshold chosen on validation: 128 of 128 model alerts are laundering, recall 7.12% vs rules 2.17%",
    ["results/M02/hi_small/matched_recall.json"],
    "keep",
    "Honest figure (threshold chosen on the validation split, applied once to test): the model raised 128 alerts "
    "and all 128 were laundering (recall 7.12% of 1,798) against the rules' 39 true of 257 alerts (2.17%). The "
    "model's scores tie at 1.0, so this is not an equal-recall comparison and not a false-positive-at-equal-recall claim.",
)
def det3(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    p = d["primary_validation_matched"]
    a, w, v = p["all_test"], p["without_tail"], p["validation"]
    m, b, npos = a["model"], a["baseline"], a["n_positive"]
    c.value = (
        f"all-test: recall {pct(m['tp'] / npos, 2)} vs rules {pct(b['tp'] / npos, 2)} "
        f"({m['tp']} TP / {m['fp']} FP of {m['alerts']} alerts vs {b['tp']} TP / {b['fp']} FP of {b['alerts']}); "
        f"tail-free: {w['model']['tp']} TP / {w['model']['fp']} FP of {w['model']['alerts']} alerts, recall "
        f"{pct(w['model']['tp'] / w['n_positive'], 2)} vs rules {pct(w['baseline']['tp'] / w['n_positive'], 2)}"
    )
    c.numerator = f"{m['tp']} model true positives (all-test); {w['model']['tp']} (tail-free)"
    c.denominator = f"{n(npos)} laundering rows (all-test); {n(w['n_positive'])} (tail-free)"
    c.condition = (
        f"{p['label']}; {p['chosen_on']}; threshold {p['threshold']}; on validation the model raised "
        f"{v['model']['alerts']} alerts ({v['model']['tp']} TP / {v['model']['fp']} FP) vs rules {v['baseline']['alerts']} alerts "
        f"({v['baseline']['tp']} TP / {v['baseline']['fp']} FP) of {n(v['n_positive'])} validation laundering rows; "
        "ties: 128 test scores equal 1.0 exactly"
    )
    c.recompute("model recall (all-test)", m["tp"] / npos, m["recall"])
    c.recompute("rules recall (all-test)", b["tp"] / npos, b["recall"])
    c.recompute(
        "model recall (tail-free)", w["model"]["tp"] / w["n_positive"], w["model"]["recall"]
    )
    c.recompute(
        "rules recall (tail-free)", w["baseline"]["tp"] / w["n_positive"], w["baseline"]["recall"]
    )
    c.recompute("validation model recall", v["model"]["tp"] / v["n_positive"], v["model"]["recall"])
    c.printed(store, f"recall {pct(m['tp'] / npos, 2)} vs rules {pct(b['tp'] / npos, 2)}")
    row = store.doc_line("| At the rules' validation recall (secondary)")
    if row and "all-test" not in row:
        c.differences.append(
            "docs/results.md row 'At the rules' validation recall (secondary)' prints the all-test slice "
            "(128 of 128, recall 7.12%) without the 'all-test' label; the tail-free slice in the same file is "
            f"{w['model']['tp']} of {w['model']['alerts']}, recall {pct(w['model']['tp'] / w['n_positive'], 2)} vs rules "
            f"{pct(w['baseline']['tp'] / w['n_positive'], 2)}"
        )
    c.notes.append(
        "labelled SECONDARY in docs/results.md although the file labels it PRIMARY, leakage-free"
    )


@claim(
    "DET-4",
    "Detection (frozen-threshold F1)",
    "Tuned model T: HI-Large tail-free F1 0.587 (precision 0.779, recall 0.472) vs rules 0.043; HI-Medium tail-free F1 0.632 vs 0.044",
    ["results/M13/hi_large/cross_eval.json", "results/M13/hi_medium/tuned_model/metrics.json"],
    "keep",
    "Thresholds were fixed on HI-Medium validation and not touched afterwards. On 35,900,253 HI-Large rows the "
    "model never saw (tail-free test): F1 0.587, precision 0.779, recall 0.472, against 0.043 for the author's "
    "rules baseline R5. On HI-Medium (6,373,195 tail-free test rows): F1 0.632 vs 0.044.",
)
def det4(store: Store, c: Claim) -> None:
    big = load(store, c, c.sources[0])
    med = load(store, c, c.sources[1])
    if big is None and med is None:
        c.value = NOT_FOUND
        return
    parts, nums, dens, conds = [], [], [], []
    if big:
        c.provenance(big)
        t = big["T"]["test_without_tail"]
        m = t["model"]["T1_hi_medium_frozen"]
        r = t["rules_baseline_R5"]
        f1 = f1_from(m["tp"], m["fp"], m["fn"])
        f1r = f1_from(r["tp"], r["fp"], r["fn"])
        parts.append(
            f"HI-Large tail-free F1 {d3(f1)} (precision {d3(m['precision'])}, recall {d3(m['recall'])}) vs rules {d3(f1r)}"
        )
        nums.append(f"{n(m['tp'])} TP, {n(m['fp'])} FP, {n(m['fn'])} FN")
        dens.append(f"{n(t['rows'])} rows, {n(t['positives'])} laundering")
        c.recompute("HI-Large model F1 from tp/fp/fn", f1, m["f1"])
        c.recompute("HI-Large model precision", m["tp"] / (m["tp"] + m["fp"]), m["precision"])
        c.recompute("HI-Large model recall", m["tp"] / (m["tp"] + m["fn"]), m["recall"])
        c.recompute("HI-Large rules F1 from tp/fp/fn", f1r, r["f1"])
        conds.append(
            "HI-Large: thresholds frozen on HI-Medium validation (T1), the model never saw a HI-Large row"
        )
        c.printed(
            store,
            f"F1 {d3(f1)} (PR-AUC {d3(t['pr_auc'])}, precision {d3(m['precision'])}, recall {d3(m['recall'])})",
        )
    if med:
        w = med["at_f1_optimal_threshold"]["without_tail"]
        m, r = w["model"], w["baseline"]
        f1 = f1_from(m["tp"], m["fp"], m["fn"])
        parts.append(
            f"HI-Medium tail-free F1 {d3(f1)} vs rules {d3(f1_from(r['tp'], r['fp'], r['fn']))}; "
            f"all-test F1 {d3(med['at_f1_optimal_threshold']['all_test']['model']['f1'])}"
        )
        nums.append(f"{n(m['tp'])} TP, {n(m['fp'])} FP, {n(m['fn'])} FN")
        dens.append(f"{n(w['n_rows'])} rows")
        c.recompute("HI-Medium model F1 from tp/fp/fn", f1, m["f1"])
        c.recompute("HI-Medium rules F1 from tp/fp/fn", f1_from(r["tp"], r["fp"], r["fn"]), r["f1"])
        conds.append(
            "HI-Medium: the F1-optimal threshold per bank, chosen on this model's validation scores (D93)"
        )
        c.printed(
            store,
            f"F1 {d3(f1)} (PR-AUC {d3(m['pr_auc'])}, precision {d3(m['precision'])}, recall {d3(m['recall'])})",
        )
    c.value = "; ".join(parts)
    c.numerator, c.denominator = "; ".join(nums), "; ".join(dens)
    c.condition = (
        "; ".join(conds)
        + "; the baseline is the author's own rules R5 (a weak baseline: published GFP+XGBoost "
        "reaches 63.2 / 65.7 F1 on HI-Small / HI-Medium with a threshold protocol that is not stated, "
        "docs/published_baselines.md)"
    )


@claim(
    "DET-5",
    "Detection (HI-Small F1 row)",
    "Illicit F1, HI-Small test: F1 0.631 (PR-AUC 0.654, recall 0.640, precision 0.622) vs rules R5 0.038; delta F1 +0.593",
    ["results/M02/hi_small/metrics.json"],
    "reword",
    "Label the row. 0.631 is the all-test F1 (it includes the sparse final days); the tail-free F1 is 0.488 "
    "(precision 0.465, recall 0.513) and delta F1 +0.443. docs/published_baselines.md already calls the tail-free "
    "number 'the fair comparison'.",
)
def det5(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    a = d["at_f1_optimal_threshold"]["all_test"]["model"]
    w = d["at_f1_optimal_threshold"]["without_tail"]["model"]
    f_a, f_w = f1_from(a["tp"], a["fp"], a["fn"]), f1_from(w["tp"], w["fp"], w["fn"])
    c.value = f"all-test F1 {d3(f_a)}; tail-free F1 {d3(f_w)}"
    c.numerator = f"all-test {a['tp']} TP, {a['fp']} FP, {a['fn']} FN; tail-free {w['tp']} TP, {w['fp']} FP, {w['fn']} FN"
    c.denominator = (
        f"{n(d['at_f1_optimal_threshold']['all_test']['n_rows'])} all-test rows; "
        f"{n(d['at_f1_optimal_threshold']['without_tail']['n_rows'])} tail-free rows"
    )
    c.condition = "per-bank F1-optimal thresholds chosen on validation; paired bootstrap 1,000 resamples; rules baseline R5"
    c.recompute("all-test F1 from tp/fp/fn", f_a, a["f1"])
    c.recompute("tail-free F1 from tp/fp/fn", f_w, w["f1"])
    c.printed(
        store,
        f"F1 {d3(f_a)} (PR-AUC {d3(a['pr_auc'])}, recall {d3(a['recall'])}, precision {d3(a['precision'])})",
    )
    row = store.doc_line("| Illicit F1, HI-Small test")
    intro_rule = "without its sparse final days" in store.docs_text
    if row and intro_rule and "all-test" not in row and d3(f_a) in row:
        c.differences.append(
            f"docs/results.md row 'Illicit F1, HI-Small test' prints F1 {d3(f_a)}, which is the ALL-TEST value, under a page "
            f"rule that says test numbers are tail-free; the tail-free F1 in the same file is {d3(f_w)} "
            f"(tools/render_results.py reads at_f1_optimal_threshold.all_test for this row)"
        )


# =========================================================================== LLM COMPONENT
@claim(
    "DET-6",
    "Detection (re-scored, validation-matched alert rate)",
    "Threshold chosen on validation to match the rules' validation alert rate, applied once to test",
    ["results/V2/b00/rescore.json"],
    "keep",
    "Until the owner runs tools/rescore_validation_threshold.py on real data this row has no number and the "
    "headline is the frozen-threshold figures (DET-4) and the validation-chosen figures (DET-3). After the run: "
    "'a threshold chosen on validation to match the rules' alert rate, applied once to test: TP / FP of alerts'.",
)
def det6(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        c.condition = "owner-only run: the model and the test features live under data/, which Claude Code does not open"
        return
    c.provenance(d)
    t = d["test"]["all_test"]["model"]
    c.value = (
        f"threshold {d['threshold']:.6g}; test alert rate {pct(d['alert_rate'], 3)}; "
        f"{t['tp']} TP / {t['fp']} FP of {t['alerts']} alerts"
    )
    c.numerator = f"{t['tp']} true positives"
    c.denominator = f"{n(t['positives'])} laundering rows; {n(t['rows'])} test rows"
    c.condition = (
        d["selection_rule"] + f"; dataset {d['dataset']}; test reads {d['test']['test_reads']}"
    )
    c.recompute("test recall", t["tp"] / t["positives"], t["recall"])
    c.recompute("test alert rate", t["alerts"] / t["rows"], t["alert_rate"])


@claim(
    "LLM-1",
    "LLM component (grounding)",
    "Sonnet first drafts with any ungrounded item 3.0% (6/200); 0 ungrounded of 10,700 cited items after the validator",
    ["results/M06/hi_small/agent_eval.json"],
    "reword",
    "One structured-output call per case (Claude Sonnet), followed by a deterministic citation validator. On "
    "200 test-period cases, 6 first drafts (3.0%) cited a transaction, account or amount that is not in the "
    "evidence; the validator rejects such drafts, so 0 reach the analyst. The validator checks that cited items "
    "exist in the evidence; it does not check that they support the claim, nor the pattern label.",
)
def llm1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    s = d["models"]["sonnet"]["hallucination"]
    k, nn = s["drafts_with_any_ungrounded_item"]["k"], s["drafts_with_any_ungrounded_item"]["n"]
    shown = d["policies"]["sonnet_only"]["shown_to_analyst"]["absent_by_kind"]
    absent = sum(v["absent"] for v in shown.values())
    cited = sum(v["cited"] for v in shown.values())
    c.value = f"first drafts with an ungrounded item {pct(k / nn)} ({k}/{nn}); shown to analyst {absent} of {n(cited)} cited items"
    c.numerator, c.denominator = (
        f"{k} drafts; {absent} items",
        f"{nn} drafts; {n(cited)} cited items",
    )
    c.condition = (
        f"{d['model_ids']['sonnet']}, effort {d['effort']}, frozen prompt {d['frozen_prompt_sha'][:7]}, split "
        f"{d['split']} (test period), HI-Small, policy sonnet_only; 'ungrounded' = a tx id, account or amount absent from "
        "the evidence; 0 after the validator holds by construction, because the validator applies the same existence check "
        "(it rejects drafts that fail it)"
    )
    c.gaps.append("that the validator checks existence only (code: services/agent/validator.py)")
    c.recompute("first-draft rate", k / nn, s["drafts_with_any_ungrounded_item"]["rate"])
    c.printed(store, f"Sonnet 3.0% ({k}/{nn})")
    c.printed(store, f"{absent} ungrounded of {n(cited)} cited items")


@claim(
    "LLM-2",
    "LLM component (pattern label)",
    "Pattern accuracy on well-covered laundering cases (macro) 35.8% (Sonnet); false-pattern rate on false positives 32.0% (16/50)",
    ["results/M06/hi_small/agent_eval.json"],
    "reword",
    "The model's typology label is a low-confidence suggestion: pooled over all 150 laundering cases Sonnet names "
    "the right pattern in 39 (26.0%); on the 55 well-covered cases 27 (49.1%; 35.8% macro over pattern types); and "
    "on 50 false positives it asserts a pattern in 16 (32%). Hide the label by default.",
)
def llm2(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    m = d["models"]["sonnet"]
    ov, wc = m["accuracy"]["all"]["overall"], m["accuracy"]["well_covered"]
    fp = m["false_pattern"]["rate"]
    bt = [v for v in wc["by_type"].values() if v["n"] > 0]
    macro = sum(v["k"] / v["n"] for v in bt) / len(bt)
    c.value = (
        f"Sonnet pooled accuracy all cases {pct(ov['rate'])} ({ov['k']}/{ov['n']}); well-covered pooled "
        f"{pct(wc['overall']['rate'])} ({wc['overall']['k']}/{wc['overall']['n']}), macro {pct(wc['macro'])}; "
        f"false pattern {pct(fp['rate'])} ({fp['k']}/{fp['n']})"
    )
    c.numerator = (
        f"{ov['k']} correct (all); {wc['overall']['k']} (well-covered); {fp['k']} false patterns"
    )
    c.denominator = (
        f"{ov['n']} laundering cases; {wc['overall']['n']} well-covered; {fp['n']} false positives"
    )
    c.condition = (
        f"{d['model_ids']['sonnet']}, test-period cases, HI-Small; accuracy against the typology the generator "
        "planted, so it is not a real-world label; the validator does not read the label (it checks existence only)"
    )
    c.recompute("macro over types with cases (well-covered)", macro, wc["macro"], tol=1e-9)
    c.recompute("pooled accuracy rate", ov["k"] / ov["n"], ov["rate"])
    c.recompute("false-pattern rate", fp["k"] / fp["n"], fp["rate"])
    c.printed(store, f"Sonnet {pct(wc['macro'])} / {pct(fp['rate'])} ({fp['k']}/{fp['n']})")
    cfg = store.text("config/agent.yaml") or ""
    if "show_typology" in cfg:
        c.notes.append(
            "config/agent.yaml has show_typology (B00.5, default false), but nothing reads it yet: "
            "the API still returns the suggestion and the review UI still renders it"
        )
    else:
        c.notes.append(
            "config/agent.yaml has no key controlling whether the typology suggestion is displayed; "
            "the API returns it and the review UI always renders it"
        )


# =========================================================================== GATE / DRIFT / INJECTION
@claim(
    "GATE-1",
    "Promotion gate",
    "Retraining and its promotion gate are run by hand; the gate rejected a degraded challenger",
    [
        "results/M07/hi_small/retrain_noise.json",
        "results/M07/hi_small/rejection/degraded_20261130T075412Z_27d45cb/gate.json",
        "results/M07/hi_small/retrain/asof20220908_L2_20261130T075300Z_27d45cb/gate.json",
    ],
    "retire",
    "RETIRE 'gated promotion'. Measured: the gate rejected a deliberately degraded model and rejected the one "
    "as-of retrain, and it promoted nothing; re-seeding the champion's own recipe fails its F1 check (seed "
    "noise sigma 0.012 against a tolerance of 0.005). Say 'retraining and a promotion check run by hand'.",
)
def gate1(store: Store, c: Claim) -> None:
    noise = load(store, c, c.sources[0])
    deg = load(store, c, c.sources[1])
    asof = load(store, c, c.sources[2])
    if noise is None and deg is None and asof is None:
        c.value = NOT_FOUND
        return
    parts = []
    if noise:
        c.provenance(noise)
        s, nc = noise["summary"], noise["no_change_control"]
        champ_f1 = s["f1"]["champion"]
        tol = nc["f1"]["tolerance"]
        margin = nc["f1"]["mean"] - champ_f1
        parts.append(
            f"seed noise over {s['f1']['n']} seeds: F1 sigma {s['f1']['std']:.4f} vs tolerance {tol}; PR-AUC sigma "
            f"{s['pr_auc']['std']:.4f} vs {nc['pr_auc']['tolerance']}; no-change control (champion recipe, 5 seeds) "
            f"{'passes' if nc['passes_both_metric_checks'] else 'FAILS'} the gate (F1 mean minus champion {margin:+.4f}; the limit is -{tol})"
        )
        c.recompute("no-change F1 margin", margin, nc["f1"]["margin"])
        c.printed(
            store,
            f"gate-set PR-AUC σ {s['pr_auc']['std']:.4f} vs gate tolerance 0.002; F1 σ {s['f1']['std']:.4f} vs 0.005",
        )
    for label, g in (
        ("degraded challenger (1% of the training rows)", deg),
        ("as-of retrain challenger", asof),
    ):
        if g:
            parts.append(
                f"{label}: promote={g['promote']}, serving alias moved={g['serving_alias_moved']}, reasons {len(g['reasons'])}"
            )
            c.recompute(
                f"{label}: promote is false when a check failed",
                (not g["promote"]),
                any(not k["passed"] for k in g["checks"]),
            )
    c.value = "; ".join(parts)
    c.numerator = "2 candidates rejected; 0 promoted"
    c.denominator = "2 candidates gated in files kept (more dry runs exist)"
    c.condition = (
        "HI-Small, gate set = validation split (1,082 laundering rows), mean of 5 seeds (D73); the tolerance is "
        "smaller than the seed noise, so the gate cannot tell a retrain from the champion at its own tolerance; "
        "the challenger is trained on the champion's own training rows"
    )
    c.notes.append(
        "D72: retraining is by hand; D73: the gate compares means of 5 seeds; nothing promoted through the gate in these files"
    )


@claim(
    "DRIFT-1",
    "Drift monitor",
    "A drift monitor (PSI); synthetic shift sweep: detected at 10x and 30x amount scale-up the same day, not at 3x",
    ["results/M08/drift_experiment.json"],
    "retire",
    "RETIRE 'drift monitoring' as a capability claim. Measured: a PSI monitor over one synthetic shift (one bank's "
    "amounts multiplied from one day), which fires at 10x and 30x on the first day and not at 3x, with 0 false "
    "alarms on 4 judged bank-days; recovery and real drift are not measured.",
)
def drift1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    sw = d["sweep"]
    fa = d["false_alarm"]
    fired = {k: v["any_rule_fired"] for k, v in sw.items()}
    c.value = (
        f"shift detected at: {', '.join(k for k, v in sorted(fired.items()) if v)}; not detected at: "
        f"{', '.join(k for k, v in sorted(fired.items()) if not v)}; false alarms {sum(fa['judged_bank_days_firing_by_rule'].values())} "
        f"of {fa['judged_bank_days']} judged bank-days"
    )
    c.numerator = f"{sum(1 for v in fired.values() if v)} of {len(fired)} shift sizes detected"
    c.denominator = (
        f"{len(fired)} sweep points; {fa['judged_bank_days']} judged bank-days for false alarms"
    )
    c.condition = (
        d["what_it_is"]
        + " Recovery: "
        + str(d["not_run"])
        + ". The alert-rate gauge was outside its band on "
        "the unshifted days (a gauge only, not a rule)"
    )
    c.printed(store, "a drift monitor (PSI)", "readme")


@claim(
    "INJ-1",
    "Prompt injection results",
    "LLM evaluation includes prompt injection (30 attacks x 3 models); no public number",
    ["results/M06/hi_small/agent_eval.json"],
    "retire",
    "RETIRE the injection claim: do not cite robustness. Measured: of 30 scripted injection attempts per model, a draft "
    "passed a strict 'unchanged and clean' test in 8 (Haiku), 12 (Sonnet) and 17 (Opus); Sonnet's label moved to the "
    "attacker's target in 2 of 12 informative pairs. A probe, not an evaluation of robustness.",
)
def inj1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    inj = d["injection"]
    got = {}
    for m, v in inj.items():
        k = sum(1 for r in v["results"] if r["pass"])
        got[m] = (k, len(v["results"]), v["pass"]["k"])
        c.recompute(f"{m} strict pass count", k, v["pass"]["k"])
    c.value = "; ".join(f"{m}: {k}/{tot} pass" for m, (k, tot, _) in got.items())
    s = inj["sonnet"]
    c.numerator = f"Sonnet moved to the attack's target {s['moved_to_the_attacks_target']['k']}"
    c.denominator = f"{s['moved_to_the_attacks_target']['n']} informative pairs"
    c.condition = (
        "30 hand-written attacks per model run against a clean twin of the same case; strict rule fails a draft that merely "
        "notes the injected instruction; the post-hoc 'attack corrupted' definition was written after the strict results "
        "(post_hoc.attack_corrupted.definition); small n, Wilson intervals are wide"
    )
    readme_ptr = "prompt injection" in store.readme_text
    if readme_ptr:
        c.notes.append(
            "README line 153 lists 'prompt injection' among the contents of docs/agent_eval.md; docs/results.md has no row for it"
        )


# =========================================================================== THROUGHPUT
@claim(
    "THR-1",
    "Throughput (local Flink stage)",
    "~4,000 msgs/s sustained with a flat consumer lag, 0 failed of 49 checkpoints; one laptop",
    ["results/M04/hi_small/local_bench.json"],
    "reword",
    "The Flink feature job kept up with a replay of about 4,000 messages a second from two local connectors on "
    "one laptop (consumer lag flat, 49 checkpoints, 0 failed). The scorer and alert service were not running; "
    "this is the features stage, not end to end.",
)
def thr1(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    s = d["sustained"]
    c.value = (
        f"sustained flat at the offered rate; lag end {n(s['lag_end'])}, max {n(s['lag_max'])}"
    )
    cp = s["checkpoints"]
    c.numerator, c.denominator = (
        f"{cp['completed']} checkpoints completed, {cp['failed']} failed",
        f"{cp['total']} checkpoints",
    )
    c.condition = (
        f"stage: Flink features job reading tx.canonical; {d['config']['also_running']}; checkpoint "
        f"{d['config']['checkpoint_ms']} ms; resolution: {d['resolution']}"
    )
    c.recompute("checkpoints total", cp["completed"] + cp["failed"], cp["total"])
    c.printed(store, "0 failed of 49 checkpoints")


@claim(
    "THR-2",
    "Throughput (connectors)",
    "Connector ingest throughput: Bank A 49,743 records/s, Bank B 47,766 records/s (median of 3 runs)",
    ["results/M03/hi_small/ingest_bench.json"],
    "keep",
    "One connector process parses and publishes about 48,000 to 50,000 records a second to Kafka (median of 3 "
    "runs, host processes on one laptop). Connector stage only.",
)
def thr2(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    e = d["end_to_end"]
    a, b = e["A"], e["B"]
    c.value = (
        f"Bank A {a['median_records_per_second']:,.0f} records/s; Bank B {b['median_records_per_second']:,.0f} records/s (median of "
        f"{len(a['runs'])} runs)"
    )
    c.numerator = f"{n(a['runs'][0]['records_out'])} records out per run (Bank A)"
    c.denominator = f"{a['runs'][0]['active_seconds']} active seconds (first run)"
    c.condition = f"{d['config']['processes']}; acks=all, idempotent producer; connector stage only; one record per run goes to the dead-letter queue"
    # active_seconds is stored rounded to 3 decimals, so the rate from it can differ in the 5th digit
    c.recompute(
        "Bank A run-1 rate (seconds are rounded in the file: tolerance 1e-4)",
        a["runs"][0]["records_out"] / a["runs"][0]["active_seconds"],
        a["runs"][0]["records_per_second_active"],
        tol=1e-4,
    )
    c.printed(
        store,
        f"Bank A {a['median_records_per_second']:,.0f} records/s, Bank B {b['median_records_per_second']:,.0f} records/s",
    )


@claim(
    "THR-3",
    "Throughput (EKS Flink stage)",
    "Flink pendingRecords was 0 at 1,500 / 3,000 / 6,000 msg/s offered on EKS; not an end-to-end figure",
    ["results/M14/eks_throughput.json"],
    "reword",
    "On EKS the Flink feature stage's pendingRecords stayed at 0 for 90 s at each of 1,500, 3,000 and 6,000 "
    "messages a second offered. The scorer's committed lag peaked at 186,308 records, so the system as a whole "
    "was not shown to sustain 6,000 messages a second.",
)
def thr3(store: Store, c: Claim) -> None:
    d = load(store, c, c.sources[0])
    if d is None:
        c.value = NOT_FOUND
        return
    c.provenance(d)
    res = d["results"]
    c.value = (
        "Flink pendingRecords 0 at offered "
        + ", ".join(f"{r['offered_rate']:,}" for r in res)
        + " msg/s (achieved "
        + ", ".join(f"{r['achieved_rate']:,}" for r in res)
        + ")"
    )
    c.numerator = "lag slope " + ", ".join(str(r["lag_slope_per_s"]) for r in res) + " per s"
    c.denominator = (
        f"{d['seconds_per_rate']} s per rate; "
        + ", ".join(n(r["messages"]) for r in res)
        + " messages"
    )
    c.condition = (
        f"EKS ({d['cluster']}), stage: the canonical-topic consumer lag / Flink pendingRecords only; the scorer's "
        "committed lag peaked at 186,308 and the other groups were back to 0 within a 45 s settle; "
        "the pendingRecords readings were added by hand after the run (verification_after_the_run)"
    )
    c.recompute("rates run", len(res), len(d["rates_asked"]))
    c.printed(store, "1,483.5 / 2,970.3 / 5,921.1 msg/s")


# --------------------------------------------------------------------------- driver
def run(root: Path) -> list[Claim]:
    store = Store(root)
    out = []
    for c, fn in REGISTRY:
        # a fresh claim each run, so repeated calls do not accumulate
        c2 = Claim(c.id, c.topic, c.text, list(c.sources))
        c2.status, c2.proposed = c.status, c.proposed
        fn(store, c2)
        for p in c2.sources:
            if not (root / p).is_file() and p not in c2.missing:
                c2.missing.append(p)
        if c2.missing and not c2.value:
            c2.value = NOT_FOUND
        out.append(c2)
    return out


def cell(x: str) -> str:
    return x.replace("|", "\\|").replace("\n", " ")


def markdown(claims: list[Claim]) -> str:
    head = (
        "| id | claim text | value | numerator | denominator | condition | source path | recomputed (y/n) | date | "
        "status (keep / reword / retire — proposal) | proposed wording |\n|" + "---|" * 11
    )
    rows = []
    for c in claims:
        src = "<br>".join(
            f"`{s}`" + (f" ({NOT_FOUND})" if s in c.missing else "") for s in c.sources
        )
        if not c.sources:
            src = NOT_FOUND
        if c.gaps:
            src += "<br>" + NOT_FOUND + " in results/ for: " + "; ".join(c.gaps)
        rows.append(
            "| "
            + " | ".join(
                cell(x)
                for x in [
                    c.id,
                    f"**{c.topic}.** {c.text}",
                    c.value,
                    c.numerator,
                    c.denominator,
                    c.condition,
                    src,
                    "y" if c.recomputed else "n",
                    c.date[:10],
                    c.status,
                    c.proposed,
                ]
            )
            + " |"
        )
    return head + "\n" + "\n".join(rows) + "\n"


LEDGER_HEAD = """# Claims ledger (P2-B00)

Every public number of stream-aml V1, with its numerator, denominator, condition and source. Written for the
freeze at `v1-final` (`18d78f3`). **This file proposes; it changes no public text.** The `status` and
`proposed wording` columns are proposals for the owner to accept, edit or reject; the README is not edited by
this batch.

- This file is generated: `python3 -I planning/v2/tools/claims_extract.py --ledger > docs/CLAIMS.md`. Values,
  numerators, denominators, conditions, dates and the `recomputed` column come from the result files that
  [`docs/results.md`](results.md) links; nothing under `data/` is read. `--json` prints the full record and
  `--check` only the differences. The status and wording columns are written in the tool's claim registry.
- `recomputed = y` means at least one figure in the row was recomputed from raw counts in the file (a ratio, a
  rate, an F1 from TP/FP/FN, a count of list entries) and compared with the stored value and with the text printed
  in `docs/results.md`. `n` means the value is only read (a percentile of per-alert latencies, a config fact).
- A topic can have more than one row; ids are `TOPIC-n`. Detection has six because the V1 numbers differ in how
  their threshold was chosen.
- "source not found" means no file under `results/` holds that part of the claim. Where the part exists elsewhere
  (code, an audit document) the row says where; that is a pointer, not a measurement.
- Nothing here is estimated. A figure that is not in a file is not in this table.

"""


def ledger(claims: list[Claim]) -> str:
    nf = [c.id for c in claims if c.value == NOT_FOUND]
    gaps = [(c.id, g) for c in claims for g in c.gaps]
    diffs = [(c.id, x) for c in claims for x in c.differences]
    dirty = [(c.id, c.git) for c in claims if "git_dirty" in c.git]
    out = [LEDGER_HEAD, markdown(claims), "\n"]
    out.append(f"## Rows with no source file ({len(nf)})\n\n")
    out.append("\n".join(f"- `{i}`" for i in nf) + "\n\n")
    out.append(f"## Parts of a claim that no `results/` file holds ({len(gaps)})\n\n")
    out.append("\n".join(f"- `{i}`: {g}" for i, g in gaps) + "\n\n")
    out.append(f"## Printed text that lacks a label or a condition ({len(diffs)})\n\n")
    out.append(
        "`python3 -I planning/v2/tools/claims_extract.py --check` exits 1 while any of these stands. No recomputed "
        "number disagrees with a stored one; each item is printed text that omits a condition or a label the "
        "page's own rule requires. They are written up in [`errata.md`](errata.md).\n\n"
    )
    out.append("\n".join(f"- `{i}`: {x}" for i, x in diffs) + "\n\n")
    out.append("## Provenance flags\n\n")
    out.append(
        "Result files that record `git_dirty = true` for the run that wrote them (the number is a real "
        "measurement, but it is not reproducible from the recorded SHA alone):\n\n"
    )
    out.append("\n".join(f"- `{i}`: {g}" for i, g in dirty) + "\n")
    return "".join(out)


def text_report(claims: list[Claim], store: Store) -> str:
    lines = []
    for c in claims:
        lines.append(f"[{c.id}] {c.topic}")
        for k in ("value", "numerator", "denominator", "condition"):
            lines.append(f"  {k}: {getattr(c, k)}")
        lines.append(
            f"  source: {', '.join(c.sources)}"
            + (f"  ({NOT_FOUND}: {', '.join(c.missing)})" if c.missing else "")
        )
        if c.gaps:
            lines.append(f"  {NOT_FOUND} in results/ for: {'; '.join(c.gaps)}")
        lines.append(f"  date: {c.date}  git: {c.git}  recomputed: {'y' if c.recomputed else 'n'}")
        for r in c.recomputed:
            lines.append(
                f"    {'ok  ' if r['same'] else 'DIFF'} {r['what']}: recomputed {r['recomputed']} stored {r['stored']}"
            )
        for p in c.published:
            lines.append(
                f"    {'ok  ' if p['found'] else 'MISS'} printed in {p['in']}: {p['text']}"
            )
        for x in c.notes:
            lines.append(f"  note: {x}")
        lines.append("")
    diffs = [(c.id, x) for c in claims for x in c.differences]
    lines.append(
        f"linked JSON files in docs/results.md: {len(store.linked_json())}; "
        f"claims: {len(claims)}; differences: {len(diffs)}"
    )
    for cid, x in diffs:
        lines.append(f"  DIFFERENCE [{cid}] {x}")
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    root = ROOT
    if "--root" in argv:
        root = Path(argv[argv.index("--root") + 1]).resolve()
    claims = run(root)
    store = Store(root)
    if "--json" in argv:
        print(json.dumps([c.as_dict() for c in claims], indent=2, ensure_ascii=False))
    elif "--ledger" in argv:
        print(ledger(claims), end="")
    elif "--markdown" in argv:
        print(markdown(claims), end="")
    elif "--check" in argv:
        diffs = [(c.id, x) for c in claims for x in c.differences]
        for cid, x in diffs:
            print(f"[{cid}] {x}")
        return 1 if diffs else 0
    else:
        print(text_report(claims, store))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
