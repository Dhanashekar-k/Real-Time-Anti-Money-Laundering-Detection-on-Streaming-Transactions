import { useMutation } from "@tanstack/react-query";
import { useState } from "react";
import { Link } from "react-router-dom";
import { ApiError, describeError, postLikert } from "../api";
import type { LikertIn } from "../types";

const ITEMS: { key: keyof LikertIn; text: string }[] = [
  { key: "trusted_summary", text: "I trusted the summary" },
  { key: "graph_helped", text: "The graph helped" },
  { key: "would_use", text: "I'd use this" },
];

export function LikertPage() {
  const [answers, setAnswers] = useState<Partial<LikertIn>>({});
  const m = useMutation({
    mutationFn: () => postLikert(answers as LikertIn),
  });
  const complete = ITEMS.every((i) => answers[i.key] !== undefined);

  if (m.isSuccess) {
    return (
      <div className="card narrow">
        <h1>Thank you</h1>
        <p>Your answers are recorded.</p>
      </div>
    );
  }
  if (m.error instanceof ApiError && m.error.status === 409) {
    return (
      <div className="card narrow">
        <h1>Already submitted</h1>
        <p>Your answers were already submitted.</p>
      </div>
    );
  }

  return (
    <form
      className="card narrow likert"
      onSubmit={(e) => {
        e.preventDefault();
        if (complete) m.mutate();
      }}
    >
      <h1>Three questions</h1>
      <p className="muted">1 = strongly disagree, 5 = strongly agree.</p>
      {ITEMS.map((item) => (
        <fieldset key={item.key}>
          <legend>{item.text}</legend>
          <div className="scale">
            {[1, 2, 3, 4, 5].map((n) => (
              <label key={n}>
                <input
                  type="radio"
                  name={item.key}
                  value={n}
                  checked={answers[item.key] === n}
                  onChange={() => setAnswers((a) => ({ ...a, [item.key]: n }))}
                />
                {n}
              </label>
            ))}
          </div>
        </fieldset>
      ))}
      <button type="submit" className="primary" disabled={!complete || m.isPending}>
        {m.isPending ? "Sending…" : "Submit"}
      </button>
      {m.isError && <p className="notice error">{describeError(m.error)}</p>}
      <p>
        <Link to="/">Back to the queue</Link>
      </p>
    </form>
  );
}
