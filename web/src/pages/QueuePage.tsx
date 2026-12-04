import { useInfiniteQuery } from "@tanstack/react-query";
import { useCallback, useEffect, useMemo, useState } from "react";
import { useNavigate } from "react-router-dom";
import { describeError, fetchCases, type CaseQuery } from "../api";
import { formatAge, isStudyList, nextOpenCase } from "../lib";
import type { CaseRow, Mode } from "../types";

// contracts/postgres_schema.sql: cases.status
const STATUSES = ["", "open", "drafting", "ready", "needs_review", "decided"];

export function QueuePage() {
  const nav = useNavigate();
  const [status, setStatus] = useState("");
  const [sort, setSort] = useState<CaseQuery["sort"]>("max_score");
  const [openAs, setOpenAs] = useState<Mode>("assisted");
  const [sel, setSel] = useState(0);

  const q = useInfiniteQuery({
    queryKey: ["cases", status, sort],
    queryFn: ({ pageParam }) => fetchCases({ status: status || undefined, sort, cursor: pageParam }),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor ?? undefined,
  });

  const rows: CaseRow[] = useMemo(() => q.data?.pages.flatMap((p) => p.cases) ?? [], [q.data]);
  const study = isStudyList(rows);
  const hasPosition = rows.some((r) => r.position !== null);
  const hasPractice = rows.some((r) => r.practice !== null);

  const open = useCallback(
    (r: CaseRow) => nav(`/cases/${r.case_id}?mode=${r.mode ?? openAs}`),
    [nav, openAs],
  );

  const openNext = () => {
    const next = nextOpenCase(rows);
    if (next) open(next);
    else nav("/done");
  };

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const t = e.target as HTMLElement | null;
      if (t && ["INPUT", "SELECT", "TEXTAREA"].includes(t.tagName)) return;
      if (e.key === "j") setSel((i) => Math.min(i + 1, Math.max(rows.length - 1, 0)));
      else if (e.key === "k") setSel((i) => Math.max(i - 1, 0));
      else if (e.key === "Enter") {
        const r = rows[sel];
        if (r) open(r);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [rows, sel, open]);

  useEffect(() => {
    document.querySelector(".queue tr.selected")?.scrollIntoView({ block: "nearest" });
  }, [sel]);

  const now = Date.now();

  return (
    <section>
      <div className="toolbar">
        <h1>Queue</h1>
        <label>
          Status
          <select value={status} onChange={(e) => (setStatus(e.target.value), setSel(0))}>
            {STATUSES.map((s) => (
              <option key={s} value={s}>
                {s || "all"}
              </option>
            ))}
          </select>
        </label>
        {!study && (
          <>
            <label>
              Sort
              <select
                value={sort}
                onChange={(e) => (setSort(e.target.value as CaseQuery["sort"]), setSel(0))}
              >
                <option value="max_score">max score</option>
                <option value="age">age</option>
                <option value="case_id">case id</option>
              </select>
            </label>
            <label>
              Open as
              <select value={openAs} onChange={(e) => setOpenAs(e.target.value as Mode)}>
                <option value="assisted">assisted</option>
                <option value="baseline">baseline</option>
              </select>
            </label>
          </>
        )}
        {study && (
          <button type="button" className="primary" onClick={openNext}>
            Next case
          </button>
        )}
        <span className="grow" />
        <span className="muted hint">j / k move, Enter opens</span>
      </div>

      {q.isPending && <p className="notice">Loading cases…</p>}
      {q.isError && <p className="notice error">{describeError(q.error)}</p>}
      {q.isSuccess && rows.length === 0 && <p className="notice">No cases.</p>}

      {rows.length > 0 && (
        <table className="data queue">
          <thead>
            <tr>
              {hasPosition && <th className="num">#</th>}
              <th className="num">Case</th>
              <th>Bank</th>
              <th>Subject</th>
              <th className="num">Max score</th>
              <th className="num">Alerts</th>
              <th>Status</th>
              <th>Age</th>
              {study && <th>Mode</th>}
              {hasPractice && <th />}
            </tr>
          </thead>
          <tbody>
            {rows.map((r, i) => (
              <tr
                key={r.case_id}
                className={[i === sel ? "selected" : "", r.status === "decided" ? "done" : ""].join(" ")}
                onClick={() => (setSel(i), open(r))}
              >
                {hasPosition && <td className="num">{r.position ?? ""}</td>}
                <td className="num">{r.case_id}</td>
                <td>{r.bank_id}</td>
                <td className="mono">{r.subject}</td>
                <td className="num">{r.max_score.toFixed(3)}</td>
                <td className="num">{r.n_alerts}</td>
                <td>
                  <span className={`tag status-${r.status}`}>{r.status}</span>
                </td>
                <td>{formatAge(r.created_at, now)}</td>
                {study && <td>{r.mode}</td>}
                {hasPractice && <td>{r.practice ? <span className="tag practice">practice</span> : null}</td>}
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {q.hasNextPage && (
        <button type="button" onClick={() => q.fetchNextPage()} disabled={q.isFetchingNextPage}>
          {q.isFetchingNextPage ? "Loading…" : "Load more"}
        </button>
      )}
    </section>
  );
}
