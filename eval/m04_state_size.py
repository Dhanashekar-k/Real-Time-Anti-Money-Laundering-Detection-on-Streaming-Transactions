"""M04 preflight P1(c): how much keyed state does the feature job hold, distinct sets included?

    uv run python -m eval.m04_state_size --ds hi_small   # needs the SSD and the Flink TaskManager

Writes results/M04/<ds>/preflight_state_size.json. Reads only tx_id, event_ts_ms, sender_key,
receiver_key from the lake (no label column, rule 2) and prints aggregates, never rows.

Two counts at a moment t, both over every leg (an OUT leg on the sender, an IN leg on the receiver):
  strict  entries with ts > t - 72 h: what the features need;
  lazy    what the designed job really holds (manual section 3): an account evicts only when it next
          has a leg and its cleanup timer clears it 72 h after its LAST leg, so a quiet account
          holds everything from the 72 h before its last leg. Never below strict.
For each: legs, accounts holding anything, (account, direction, counterparty) distinct triples (a
self-transfer leg is a deque entry but not a counterparty, D43), multiset elements, and the largest
number of entries on one account. Sampled every `--sample-hours` of event time, plus the exact
strict peak. The skeleton's two counts (out_count_1h/in_count_1h) exercise none of this.

The memory figure comes from `tests/parity/preflight/StateSizer.java`, a STAND-IN for AccountLog
built at the measured shape (not the production class, which a human writes): its retained bytes
per leg is an estimate and excludes Flink's own per-key state-table overhead.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import urllib.request
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np

WINDOW_MS = 72 * 3_600_000
HOUR_MS = 3_600_000
FLINK_REST = "http://127.0.0.1:8081"


def _kept_legs(
    ts: np.ndarray,
    sender: np.ndarray,
    receiver: np.ndarray,
    n_accounts: int,
    i: int,
    window_ms: int,
    lazy: bool,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """(account, counterparty, direction, is_self) of every leg held after transaction i."""
    t = int(ts[i])
    lo = int(np.searchsorted(ts, t - (2 * window_ms if lazy else window_ms), side="right"))
    s, r, tt = sender[lo : i + 1], receiver[lo : i + 1], ts[lo : i + 1]
    acct = np.concatenate([s, r])
    cp = np.concatenate([r, s])
    direction = np.concatenate([np.zeros(s.size, np.int8), np.ones(s.size, np.int8)])
    leg_ts = np.concatenate([tt, tt])
    is_self = acct == cp
    if lazy:
        last = np.full(n_accounts, -1, dtype=np.int64)
        np.maximum.at(last, acct, leg_ts)
        last_of = last[acct]
        keep = (last_of >= t - window_ms) & (leg_ts > last_of - window_ms)
    else:
        keep = leg_ts > t - window_ms
    return acct[keep], cp[keep], direction[keep], is_self[keep]


def state_at(
    ts: np.ndarray,
    sender: np.ndarray,
    receiver: np.ndarray,
    n_accounts: int,
    i: int,
    window_ms: int = WINDOW_MS,
    lazy: bool = False,
) -> dict[str, int]:
    """The state counts after transaction i (transactions sorted by (ts, tx_id))."""
    acct, cp, direction, is_self = _kept_legs(ts, sender, receiver, n_accounts, i, window_ms, lazy)
    counterparty = ~is_self
    key = (acct[counterparty].astype(np.int64) * 2 + direction[counterparty]) * n_accounts + cp[
        counterparty
    ]
    return {
        "legs": int(acct.size),
        "active_accounts": int(np.unique(acct).size),
        "max_entries_one_account": int(np.bincount(acct, minlength=n_accounts).max())
        if acct.size
        else 0,
        "distinct_triples": int(np.unique(key).size),
        "multiset_elements": int(counterparty.sum()),
    }


def shape_at(
    ts: np.ndarray,
    sender: np.ndarray,
    receiver: np.ndarray,
    n_accounts: int,
    i: int,
    lazy: bool,
) -> Any:
    """Per account: deque entries and the out/in multiset sizes, as a DataFrame."""
    import pandas as pd

    acct, cp, direction, is_self = _kept_legs(ts, sender, receiver, n_accounts, i, WINDOW_MS, lazy)
    df = pd.DataFrame({"acct": acct, "cp": cp, "dir": direction, "self": is_self})
    out = pd.DataFrame({"deque_entries": df.groupby("acct").size()})
    grouped = df[~df["self"]].groupby(["acct", "dir"])["cp"].agg(["size", "nunique"]).unstack("dir")
    for d, name in ((0, "out"), (1, "in")):
        out[f"{name}_elems"] = grouped[("size", d)] if ("size", d) in grouped else 0
        out[f"{name}_distinct"] = grouped[("nunique", d)] if ("nunique", d) in grouped else 0
    return out.fillna(0).astype(np.int64)


def load_transactions(ds: str) -> tuple[np.ndarray, np.ndarray, np.ndarray, int]:
    """(ts, sender index, receiver index, n accounts), sorted by (event_ts_ms, tx_id)."""
    import pyarrow as pa
    import pyarrow.compute as pc
    from pyiceberg.catalog.sql import SqlCatalog

    from batch.spark import common

    catalog = SqlCatalog("lake", uri=common.pyiceberg_uri(), warehouse=f"file://{common.WAREHOUSE}")
    table = catalog.load_table(f"aml_{ds}.raw_transactions")
    arrow = table.scan(
        selected_fields=("tx_id", "event_ts_ms", "sender_key", "receiver_key")
    ).to_arrow()
    order = np.lexsort((arrow.column("tx_id").to_numpy(), arrow.column("event_ts_ms").to_numpy()))
    arrow = arrow.take(pa.array(order))
    both = pa.chunked_array(arrow.column("sender_key").chunks + arrow.column("receiver_key").chunks)
    encoded = pc.dictionary_encode(both).combine_chunks()
    indices = encoded.indices.to_numpy(zero_copy_only=False).astype(np.int64)
    n = arrow.num_rows
    return (
        arrow.column("event_ts_ms").to_numpy().astype(np.int64),
        indices[:n],
        indices[n:],
        len(encoded.dictionary),
    )


def tm_memory() -> dict[str, Any]:
    """The TaskManager's memory configuration as the Flink REST API reports it (read-only)."""
    with urllib.request.urlopen(FLINK_REST + "/taskmanagers", timeout=10) as resp:  # noqa: S310
        tms = json.loads(resp.read())["taskmanagers"]
    if not tms:
        return {"error": "no TaskManager registered"}
    with urllib.request.urlopen(  # noqa: S310
        f"{FLINK_REST}/taskmanagers/{tms[0]['id']}", timeout=10
    ) as resp:
        return json.loads(resp.read()).get("memoryConfiguration", {})


def run_stand_in(
    root: Path, shape_csv: Path, accounts_ever: int, variant: str, xmx_mb: int
) -> dict[str, Any]:
    out = subprocess.run(
        [
            "java",
            f"-Xmx{xmx_mb}m",
            str(root / "tests/parity/preflight/StateSizer.java"),
            str(shape_csv),
            str(accounts_ever),
            variant,
        ],  # fmt: skip
        capture_output=True,
        text=True,
        timeout=1800,
        check=False,
    )
    last = out.stdout.strip().splitlines()[-1] if out.stdout.strip() else ""
    try:
        doc = json.loads(last)
    except json.JSONDecodeError:
        doc = {
            "error": f"no JSON from StateSizer (exit {out.returncode})",
            "stderr": out.stderr[-500:],
        }
    return {"variant": variant, "xmx_mb": xmx_mb, **doc}


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", default="hi_small", choices=["hi_small", "hi_medium"])
    parser.add_argument("--sample-hours", type=int, default=4)
    parser.add_argument("--big-heap-mb", type=int, default=6144)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    common.require_data_root()

    ts, sender, receiver, n_accounts = load_transactions(args.ds)
    n_tx = int(ts.size)
    # exact strict peak: transactions in (t - W, t] for every t
    starts = np.searchsorted(ts, ts - WINDOW_MS, side="right")
    strict_counts = np.arange(n_tx) - starts + 1
    peak_i = int(np.argmax(strict_counts))

    first = int(ts[0])
    sample_times = np.arange(first, int(ts[-1]), args.sample_hours * HOUR_MS)
    sample_idx = sorted({int(np.searchsorted(ts, t, side="right")) - 1 for t in sample_times})
    sample_idx = [i for i in sample_idx if i >= 0] + [peak_i]

    def over_samples(lazy: bool) -> tuple[dict[str, int], int, dict[str, Any]]:
        best: dict[str, int] = {}
        best_i, best_state = peak_i, {}
        for i in sample_idx:
            s = state_at(ts, sender, receiver, n_accounts, i, WINDOW_MS, lazy)
            for k, v in s.items():
                best[k] = max(best.get(k, 0), v)
            if not best_state or s["legs"] > best_state["legs"]:
                best_i, best_state = i, s
        return best, best_i, best_state

    strict_max, strict_i, strict_state = over_samples(False)
    lazy_max, lazy_i, lazy_state = over_samples(True)

    shape = shape_at(ts, sender, receiver, n_accounts, lazy_i, lazy=True)
    scratch = common.ROOT / "var" / "m04_state_shape"
    scratch.mkdir(parents=True, exist_ok=True)
    shape_csv = scratch / f"{args.ds}_lazy_peak.csv"
    shape.to_csv(shape_csv, header=False)

    memory = tm_memory()
    heap_mb = int((memory.get("frameworkHeap", 0) + memory.get("taskHeap", 0)) / (1024 * 1024))
    stand_in = []
    for variant in ("shared", "fresh"):
        for xmx in sorted({heap_mb, args.big_heap_mb}) if heap_mb else [args.big_heap_mb]:
            stand_in.append(run_stand_in(common.ROOT, shape_csv, n_accounts, variant, xmx))

    def at(i: int) -> dict[str, Any]:
        return {"event_ts_ms": int(ts[i]), "tx_index": i}

    doc = {
        "dataset": args.ds,
        "window_ms": WINDOW_MS,
        "transactions": n_tx,
        "accounts_ever_seen": n_accounts,
        "sampling": {"every_event_hours": args.sample_hours, "samples": len(sample_idx)},
        "strict": {
            "exact_peak_window": {
                **at(peak_i),
                "transactions_in_window": int(strict_counts[peak_i]),
                **state_at(ts, sender, receiver, n_accounts, peak_i, WINDOW_MS, False),
            },
            "sampled_max_per_metric": strict_max,
            "sample_with_most_legs": {**at(strict_i), **strict_state},
        },
        "lazy": {
            "sampled_max_per_metric": lazy_max,
            "sample_with_most_legs": {**at(lazy_i), **lazy_state},
        },
        "flink_taskmanager_memory_bytes": memory,
        "stand_in_heap_budget_mb": heap_mb,
        "stand_in": stand_in,
        "stand_in_input": {
            "shape_file": str(shape_csv.relative_to(common.ROOT)),
            "accounts_in_shape": int(shape.shape[0]),
        },
        "caveats": [
            "The stand-in is not the production AccountLog; its bytes per leg is an estimate.",
            "Flink's own per-key state-table entries are not included.",
            "Maxima are over event-time samples, not every transaction (the strict peak is exact).",
            "Pending (not yet watermarked) legs are not counted; they are a small fraction.",
        ],
        **common.provenance(),
    }
    out = args.out or common.ROOT / "results" / "M04" / args.ds / "preflight_state_size.json"
    common.write_json(out, doc)
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
