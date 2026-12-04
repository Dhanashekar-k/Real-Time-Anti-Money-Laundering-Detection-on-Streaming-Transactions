import cytoscape from "cytoscape";
import { useEffect, useRef, useState } from "react";
import { chipId, edgeWidth, formatUsd, formatUtc, parseChipId } from "../lib";
import type { EdgeOut, NodeOut } from "../types";

interface Props {
  nodes: NodeOut[];
  edges: EdgeOut[];
  subject: string;
  selectedTx: number | null;
  onSelect: (txId: number | null) => void;
}

interface Tip {
  x: number;
  y: number;
  text: string;
}

export function GraphPane({ nodes, edges, subject, selectedTx, onSelect }: Props) {
  const box = useRef<HTMLDivElement>(null);
  const cy = useRef<cytoscape.Core | null>(null);
  const onSelectRef = useRef(onSelect);
  onSelectRef.current = onSelect;
  const [tip, setTip] = useState<Tip | null>(null);
  const [labels, setLabels] = useState(false);

  useEffect(() => {
    if (!box.current) return;
    const known = new Set(nodes.map((n) => n.account));
    const maxHop = Math.max(0, ...nodes.map((n) => n.hop));
    const nodeEls: cytoscape.ElementDefinition[] = nodes.map((n) => ({
      data: { id: n.account, label: n.account, hop: n.hop, bank: n.bank, subject: n.account === subject },
    }));
    // an edge whose endpoint is missing from the node list (a truncated neighbourhood) still draws
    for (const e of edges) {
      for (const a of [e.sender, e.receiver]) {
        if (!known.has(a)) {
          known.add(a);
          nodeEls.push({ data: { id: a, label: a, hop: maxHop + 1, bank: "", subject: false } });
        }
      }
    }
    const edgeEls: cytoscape.ElementDefinition[] = edges.map((e) => ({
      data: {
        id: chipId(e.tx_id),
        source: e.sender,
        target: e.receiver,
        width: edgeWidth(e.amount_usd_cents),
        alerted: e.alerted ? 1 : 0,
        tip: `tx ${e.tx_id} · ${formatUsd(e.amount_usd_cents)} · ${formatUtc(e.event_ts_ms)} UTC`,
        label: formatUsd(e.amount_usd_cents),
      },
    }));
    const top = Math.max(0, ...nodeEls.map((n) => Number(n.data.hop)));

    const inst = cytoscape({
      container: box.current,
      elements: [...nodeEls, ...edgeEls],
      layout: {
        name: "concentric",
        concentric: (n: cytoscape.NodeSingular) => top + 1 - Number(n.data("hop")),
        levelWidth: () => 1,
        minNodeSpacing: 28,
        padding: 24,
        animate: false,
      },
      minZoom: 0.2,
      maxZoom: 3,
      style: [
        {
          selector: "node",
          style: {
            label: "data(label)",
            "font-size": 10,
            "text-valign": "bottom",
            "text-margin-y": 3,
            "background-color": "#9aa5b1",
            width: 16,
            height: 16,
            color: "#33414d",
          },
        },
        {
          selector: "node[?subject]",
          style: {
            "background-color": "#1f4fd8",
            width: 30,
            height: 30,
            "font-weight": "bold",
            "border-width": 3,
            "border-color": "#9db5f5",
          },
        },
        {
          selector: "edge",
          style: {
            width: "data(width)",
            "line-color": "#aab4be",
            "target-arrow-color": "#aab4be",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            "arrow-scale": 0.8,
            "font-size": 9,
            color: "#33414d",
            "text-background-color": "#fff",
            "text-background-opacity": 0.85,
            "text-background-padding": "1px",
          },
        },
        {
          selector: "edge[alerted > 0]",
          style: {
            "line-color": "#d4380d",
            "target-arrow-color": "#d4380d",
            "line-style": "solid",
          },
        },
        {
          selector: "edge.sel",
          style: {
            "line-color": "#f5a300",
            "target-arrow-color": "#f5a300",
            "z-index": 10,
            "underlay-color": "#f5a300",
            "underlay-opacity": 0.35,
            "underlay-padding": 5,
          },
        },
        { selector: "edge.labels", style: { label: "data(label)" } },
      ],
    });
    cy.current = inst;

    inst.on("mouseover", "edge", (ev) => {
      const p = ev.renderedPosition;
      setTip({ x: p.x, y: p.y, text: String(ev.target.data("tip")) });
    });
    inst.on("mouseout", "edge", () => setTip(null));
    inst.on("tap", "edge", (ev) => {
      const id = parseChipId(String(ev.target.id()));
      if (id !== null) onSelectRef.current(id);
    });
    inst.on("tap", (ev) => {
      if (ev.target === inst) onSelectRef.current(null);
    });
    return () => {
      inst.destroy();
      cy.current = null;
    };
  }, [nodes, edges, subject]);

  useEffect(() => {
    const inst = cy.current;
    if (!inst) return;
    inst.edges().removeClass("sel");
    if (selectedTx !== null) {
      const el = inst.getElementById(chipId(selectedTx));
      if (el.nonempty()) el.addClass("sel");
    }
  }, [selectedTx, nodes, edges, subject]);

  useEffect(() => {
    cy.current?.edges().toggleClass("labels", labels);
  }, [labels, nodes, edges, subject]);

  return (
    <div className="graph">
      <div className="row">
        <h2>Graph</h2>
        <span className="muted small">
          rings = hops from the subject · width ~ log(amount) · <span className="red">red</span> = alerted
        </span>
        <span className="grow" />
        <label className="inline">
          <input type="checkbox" checked={labels} onChange={(e) => setLabels(e.target.checked)} /> amounts
        </label>
        <button type="button" onClick={() => cy.current?.fit(undefined, 24)}>
          Fit
        </button>
      </div>
      <div className="canvas-wrap">
        <div className="canvas" ref={box} />
        {tip && (
          <div className="tooltip" style={{ left: tip.x + 12, top: tip.y + 12 }}>
            {tip.text}
          </div>
        )}
      </div>
    </div>
  );
}
