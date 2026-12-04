import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { useNavigate } from "react-router-dom";
import { describeError, fetchCases, postDecision } from "../api";
import { buildDecision, isStudyList, nextOpenCase, reasonCodesFor } from "../lib";
import type { CaseDetail, Decision } from "../types";

export function DecisionForm({ detail, caseId }: { detail: CaseDetail; caseId: number }) {
  const nav = useNavigate();
  const qc = useQueryClient();
  const original = detail.ui_mode === "assisted" && detail.draft ? detail.draft.narrative : null;
  const [decision, setDecision] = useState<Decision | "">("");
  const [reason, setReason] = useState("");
  const [narrative, setNarrative] = useState(original ?? "");
  const [recorded, setRecorded] = useState(false);
  const [nextBusy, setNextBusy] = useState(false);

  const codes = reasonCodesFor(detail.reason_codes, decision);
  const locked = detail.decided || recorded;

  const submit = useMutation({
    mutationFn: () => {
      if (decision === "") throw new Error("choose escalate or dismiss");
      return postDecision(caseId, buildDecision(decision, reason, detail.ui_mode, original, narrative));
    },
    onSuccess: () => {
      setRecorded(true);
      void qc.invalidateQueries({ queryKey: ["case", caseId] });
      void qc.invalidateQueries({ queryKey: ["cases"] });
    },
  });

  const goNext = async () => {
    setNextBusy(true);
    try {
      const list = await qc.fetchQuery({
        queryKey: ["cases-next"],
        queryFn: () => fetchCases({ sort: "max_score", limit: 200 }),
        staleTime: 0,
      });
      const next = nextOpenCase(list.cases, caseId);
      const study = isStudyList(list.cases);
      if (next) nav(`/cases/${next.case_id}?mode=${next.mode ?? detail.ui_mode}`);
      else nav(study ? "/done" : "/");
    } catch {
      nav("/");
    } finally {
      setNextBusy(false);
    }
  };

  return (
    <form
      className="card decision"
      onSubmit={(e) => {
        e.preventDefault();
        if (!locked && decision !== "" && reason !== "") submit.mutate();
      }}
    >
      <h2>Decision</h2>
      {detail.decided && !recorded && <p className="notice">This case has already been decided.</p>}

      <fieldset disabled={locked || submit.isPending}>
        <div className="radios">
          {(["escalate", "dismiss"] as const).map((d) => (
            <label key={d} className={decision === d ? "on" : ""}>
              <input
                type="radio"
                name="decision"
                value={d}
                checked={decision === d}
                onChange={() => (setDecision(d), setReason(""))}
              />{" "}
              {d}
            </label>
          ))}
        </div>

        <label>
          Reason code
          <select value={reason} onChange={(e) => setReason(e.target.value)} disabled={decision === ""}>
            <option value="">{decision === "" ? "choose a decision first" : "choose a reason"}</option>
            {codes.map((c) => (
              <option key={c} value={c}>
                {c}
              </option>
            ))}
          </select>
        </label>

        {original !== null && (
          <label>
            Narrative <span className="muted">(edit if needed)</span>
            <textarea rows={8} value={narrative} onChange={(e) => setNarrative(e.target.value)} />
          </label>
        )}

        <button type="submit" className="primary" disabled={decision === "" || reason === ""}>
          {submit.isPending ? "Submitting…" : "Submit decision"}
        </button>
      </fieldset>

      {submit.isError && <p className="notice error">{describeError(submit.error)}</p>}

      {recorded && (
        <div className="notice ok">
          <strong>Decision recorded.</strong>{" "}
          <button type="button" className="primary" onClick={goNext} disabled={nextBusy}>
            Next case
          </button>
        </div>
      )}
    </form>
  );
}
