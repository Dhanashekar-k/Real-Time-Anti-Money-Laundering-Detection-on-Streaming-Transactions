import { useState } from "react";
import type { Identity } from "../types";

export function StartScreen({ onStart }: { onStart: (id: Identity) => void }) {
  const [reviewer, setReviewer] = useState("");
  const [bank, setBank] = useState("A");
  const name = reviewer.trim();

  return (
    <form
      className="card start"
      onSubmit={(e) => {
        e.preventDefault();
        if (name) onStart({ reviewer: name.slice(0, 64), bank: bank.trim() || "A" });
      }}
    >
      <h1>Case review</h1>
      <label>
        Your name
        <input
          autoFocus
          value={reviewer}
          maxLength={64}
          onChange={(e) => setReviewer(e.target.value)}
          placeholder="e.g. R1"
        />
      </label>
      <label>
        Bank <span className="muted">(optional; ignored in the study)</span>
        <input value={bank} maxLength={16} onChange={(e) => setBank(e.target.value)} />
      </label>
      <button type="submit" className="primary" disabled={!name}>
        Start
      </button>
    </form>
  );
}
