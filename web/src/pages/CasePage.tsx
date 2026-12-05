import { useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";
import { describeError, fetchCase, postViewStart } from "../api";
import { AuditTab } from "../components/AuditTab";
import { DecisionForm } from "../components/DecisionForm";
import { DraftPane } from "../components/DraftPane";
import { EvidenceTable } from "../components/EvidenceTable";
import { GraphPane } from "../components/GraphPane";
import { MetaPane } from "../components/MetaPane";
import { ModelPanel } from "../components/ModelPanel";
import { topAlert } from "../lib";
import { useSession } from "../session";
import type { Mode } from "../types";

export function CasePage() {
  const { id } = useParams();
  const caseId = Number(id);
  if (!Number.isInteger(caseId)) return <p className="notice error">Bad case id.</p>;
  // keyed: a new case id is a new page visit, so view_start fires once per visit
  return <CaseView key={caseId} caseId={caseId} />;
}

function CaseView({ caseId }: { caseId: number }) {
  const { identity } = useSession();
  const [params, setParams] = useSearchParams();
  const [requested] = useState<Mode>(params.get("mode") === "baseline" ? "baseline" : "assisted");
  const [tab, setTab] = useState<"case" | "audit">("case");
  const [selectedTx, setSelectedTx] = useState<number | null>(null);

  // view_start exactly once per visit (the ref survives StrictMode's second effect run)
  const started = useRef(false);
  const [viewStarted, setViewStarted] = useState(false);
  const [startError, setStartError] = useState<string | null>(null);
  useEffect(() => {
    if (started.current) return;
    started.current = true;
    postViewStart(caseId, identity.reviewer, requested)
      .catch((e: unknown) => setStartError(describeError(e)))
      .finally(() => setViewStarted(true));
  }, [caseId, identity.reviewer, requested]);

  const q = useQuery({
    queryKey: ["case", caseId, requested],
    queryFn: () => fetchCase(caseId, requested),
    enabled: viewStarted,
  });
  const d = q.data;

  // the server's mode wins; make the URL say so
  const urlMode = params.get("mode");
  useEffect(() => {
    if (d && urlMode !== d.ui_mode) setParams({ mode: d.ui_mode }, { replace: true });
  }, [d, urlMode, setParams]);

  if (!viewStarted || q.isPending) return <p className="notice">Loading case…</p>;
  if (q.isError || !d) {
    return (
      <p className="notice error">
        {describeError(q.error)} <Link to="/">Back to the queue</Link>
      </p>
    );
  }

  const assisted = d.ui_mode === "assisted";
  const showGraph = assisted && d.evidence?.nodes != null;
  const topScore = topAlert(d.alerts);

  const table = d.evidence ? (
    <EvidenceTable evidence={d.evidence} selectedTx={selectedTx} onSelect={setSelectedTx} />
  ) : (
    <p className="notice">No evidence stored for this case.</p>
  );

  return (
    <section className="case">
      <div className="toolbar">
        <Link to="/">&larr; Queue</Link>
        <h1>
          Case {d.case_id} <span className="mono muted">{d.subject}</span>
        </h1>
        <span className={`tag status-${d.status}`}>{d.status}</span>
        {d.practice && <span className="tag practice">practice</span>}
        {d.position !== null && <span className="muted">case {d.position}</span>}
        <span className="grow" />
        <div className="tabs" role="tablist">
          <button type="button" role="tab" aria-selected={tab === "case"} onClick={() => setTab("case")}>
            Case
          </button>
          <button type="button" role="tab" aria-selected={tab === "audit"} onClick={() => setTab("audit")}>
            Audit ({d.audit.length})
          </button>
        </div>
      </div>
      {startError && <p className="notice error">view_start: {startError}</p>}
      {d.position !== null && (
        <p className="muted study-hint">
          Please use Next case; don&apos;t reload or go back to the queue mid-case.
        </p>
      )}

      {tab === "audit" ? (
        <AuditTab audit={d.audit} />
      ) : (
        <>
          <div className={`case-grid ${showGraph ? "assisted" : "baseline"}`}>
            <aside className="pane left">
              {assisted && d.draft ? (
                <DraftPane draft={d.draft} selectedTx={selectedTx} onSelect={setSelectedTx} />
              ) : assisted ? (
                <div className="card">
                  <h2>Draft</h2>
                  <p className="muted">No draft is available for this case.</p>
                </div>
              ) : (
                <MetaPane detail={d} />
              )}
            </aside>

            {showGraph && d.evidence?.nodes ? (
              <div className="pane center">
                <GraphPane
                  nodes={d.evidence.nodes}
                  edges={d.evidence.edges}
                  subject={d.subject}
                  selectedTx={selectedTx}
                  onSelect={setSelectedTx}
                />
              </div>
            ) : (
              <div className="pane center">{table}</div>
            )}

            <aside className="pane right">
              <ModelPanel alert={topScore} assisted={assisted} />
              <DecisionForm detail={d} caseId={caseId} />
            </aside>
          </div>
          {showGraph && <div className="bottom">{table}</div>}
        </>
      )}
    </section>
  );
}
