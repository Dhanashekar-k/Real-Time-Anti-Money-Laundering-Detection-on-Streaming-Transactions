"""One full scripted study session as `R0-dryrun` in a throwaway database, through the HTTP API.

    uv run python -m scripts.study_dry_run [--keep]

Seeds `aml_m10_dryrun` (never the real study database), plays 22 cases through the API as a
reviewer would (view_start, a decision, an edit on some assisted cases, the Likert), runs the
export and the summary into a temporary directory, checks them, and drops the database. Nothing is
written under results/M10, and the numbers it prints describe a script, not a person.
"""

from __future__ import annotations

import argparse
import tempfile
from pathlib import Path

from starlette.testclient import TestClient

from eval import m10_study as study
from services.api.app import create_app
from services.common import db

DB = "aml_m10_dryrun"
WHO = "R0-dryrun"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--keep", action="store_true", help="do not drop the database at the end")
    args = p.parse_args(argv)
    study.seed(DB, [WHO], recreate=True, force=True, log=lambda _m: None)
    pool = db.api_pool(dbname=DB, max_size=2)
    try:
        client = TestClient(create_app(pool))
        h = {"X-Reviewer": WHO}
        queue = client.get("/cases", headers=h).json()["cases"]
        assert len(queue) == 22, len(queue)
        edited = 0
        for row in queue:
            case = row["case_id"]
            seen = client.get(f"/cases/{case}", params={"mode": "assisted"}, headers=h).json()
            assert seen["ui_mode"] == row["mode"]
            if row["mode"] == "baseline":
                assert seen["draft"] is None and seen["evidence"]["nodes"] is None
            ok = client.post(
                "/study/events",
                json={"case_id": case, "reviewer": WHO, "event": "view_start"},
                headers=h,
            )
            assert ok.status_code == 200, ok.text
            escalate = case % 2 == 0  # a scripted rule, not a judgement
            body = {
                "decision": "escalate" if escalate else "dismiss",
                "reason_code": "other_suspicious" if escalate else "other_benign",
            }
            if row["mode"] == "assisted" and seen["draft"] and case % 3 == 0:
                body["edited_narrative"] = seen["draft"]["narrative"] + " Checked the table."
                edited += 1
            done = client.post(f"/cases/{case}/decision", json=body, headers=h)
            assert done.status_code == 200, done.text
            assert client.post(f"/cases/{case}/decision", json=body, headers=h).status_code == 409
        likert = {"trusted_summary": 3, "graph_helped": 4, "would_use": 4}
        assert client.post("/study/likert", json=likert, headers=h).status_code == 201
        out = Path(tempfile.mkdtemp(prefix="m10_dryrun_"))
        rows = study.export_rows(DB, study.case_codes(DB))
        study.write_csv(rows, out / "triage_raw.csv")
        summary = study.summarize(study.read_csv(out / "triage_raw.csv"))
        assert len(rows) == 22 and summary["n_decisions_study_cases"] == 20
        assert summary["n_practice_decisions_excluded"] == 2
        assert summary["pooled"]["baseline"]["n"] == 10 and summary["pooled"]["assisted"]["n"] == 10
        counts = study.reset(DB, WHO)
        assert counts["decisions"] == 22 and not study.export_rows(DB, study.case_codes(DB))
        print(f"dry run ok: 22 decisions, {edited} edits, export + summary + reset in {out}")
        print(f"reset: {counts}")
    finally:
        pool.close()
        if not args.keep:
            with study.admin_connect("postgres") as conn:
                conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            print(f"dropped {DB}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
