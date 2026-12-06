"""Kafka disk budget of the scale replay (D83, M09).

Can the whole HI-Large replay stay in the topics, and which `retention.bytes` per partition keeps
every broker's volume from filling?

Why: replayed records carry their 2022 event time as the Kafka timestamp, so ANY time retention
(24 h, 48 h) deletes them while the replay runs (seen on kind). Time retention is therefore off
(`retention.ms=-1`) on every profile, and a per-partition size cap is the only thing that bounds
the volumes. This computes that cap from record sizes, partitions and the volume size.

What is measured, computed and assumed (all written to the output):
  measured  tx.canonical value bytes: results/M03/hi_small/risk_checks.json
            (avro_message_bytes_mean).
  measured  raw bank records: the replayer's real rendering of one HI-Small day (the busiest), the
            key plus value bytes of every message, per bank.
  measured  the share of scores that are candidates: results/M05/hi_small/hot_swap.json (66 of
            80,000).
  computed  tx.features / tx.scores: fastavro encodes the repo's own schemas (contracts/*.avsc)
            with the Confluent 5-byte frame. UPPER BOUNDS: all 85 feature values non-null (9
            bytes each; a null is 1), account keys of 13 characters (the longest example in the
            EDA, `070:100428660`).
  assumed   12 bytes of Kafka record framing per record (varints, attributes, header count; the
            v2 record format), a 16-byte key where the sizes above do not include one, and 80 %
            of a volume usable (ext4 reserves 5 %, a Kafka disk must not run to the last byte, and
            the broker deletes only every 10 s), 2 GiB kept for KRaft metadata and internal topics.
  NOT applied: compression. The replayer and the scorer produce with zstd; Flink's sink sets
            none, so tx.features is stored as written. Sizes here are uncompressed, i.e. upper
            bounds for the zstd topics.

    python -m ops.kafka_disk_budget measure   # writes results/M09/kafka_disk_budget.json (SSD)
    python -m ops.kafka_disk_budget table     # print the retention.bytes of every EKS profile
"""

from __future__ import annotations

import argparse
import io
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml

from stream import banks as banks_mod

ROOT = Path(__file__).resolve().parents[1]
HELM = ROOT / "infra" / "helm"
OUT = ROOT / "results" / "M09" / "kafka_disk_budget.json"  # two banks (D83)
OUT_OWNERS3 = ROOT / "results" / "M14" / "kafka_disk_budget.json"  # three banks (M14, D101)

GIB = 2**30
MIB = 2**20
USABLE_FRACTION = 0.80  # cost-guard: retention is checked every 10 s and deleted files linger 5 s
RECORD_OVERHEAD_BYTES = 12
KEY_BYTES = 16
SEGMENT_BYTES = (
    256 * MIB
)  # segment.bytes of every topic on EKS (Kafka's default is 1 GiB; see below)
INTERNAL_RESERVE_BYTES = 2 * GIB  # KRaft metadata, __consumer_offsets, __transaction_state
SMALL_TOPIC_CAP_BYTES = 1 * GIB  # tx.late and tx.dlq: one partition each, empty in a good run
HI_LARGE_ROWS = 179_702_229  # results/M09/hi_large/source_counts.json
EKS_PROFILES = ("min12", "q16", "full24")
BANK_TOPICS = ("bank_a.raw", "bank_b.raw")  # the two-bank budget of D83; `owners=3` adds bank_c.raw
BANK_TOPICS_OWNERS3 = (*BANK_TOPICS, "bank_c.raw")
SHARED_TOPICS = ("tx.canonical", "tx.features", "tx.scores")
DATA_TOPICS = (*BANK_TOPICS, *SHARED_TOPICS)
SMALL_TOPICS = ("tx.late", "tx.dlq")


def disk_bytes(value_bytes: float, key_bytes: float = KEY_BYTES) -> float:
    """Bytes a record takes in a Kafka log (uncompressed): value, key and the record framing."""
    return value_bytes + key_bytes + RECORD_OVERHEAD_BYTES


# --- record sizes --------------------------------------------------------------------------------


def avro_sizes() -> dict[str, float]:
    """tx.features and tx.scores value bytes (Confluent-framed Avro): upper bounds from the
    schemas."""
    import fastavro

    def schema(name: str) -> Any:
        return fastavro.parse_schema(json.loads((ROOT / "contracts" / f"{name}.avsc").read_text()))

    def size(parsed: Any, record: Mapping[str, Any]) -> int:
        buf = io.BytesIO()
        fastavro.schemaless_writer(buf, parsed, record)
        return 5 + len(buf.getvalue())  # magic byte + 4-byte schema id

    names = [
        line.strip()
        for line in (ROOT / "features" / "feature_names_v1.txt").read_text().splitlines()
        if line.strip()
    ]
    common = {
        "tx_id": 179_000_000,
        "bank_id": "A",
        "event_ts_ms": 1_662_336_000_000,
        "sender_key": "A:123456789012"[:13],
        "receiver_key": "B:123456789012"[:13],
        "amount_paid_usd_cents": 123_456_789,
        "spec_version": 1,
        "replay_emit_ts_ms": 1_800_000_000_000,
        "connector_ts_ms": 1_800_000_000_000,
        "features_ts_ms": 1_800_000_000_000,
    }
    values = [123456.789] * len(names)
    features = size(schema("feature_vector"), {**common, "values": values})
    score_common = {
        **{k: v for k, v in common.items()},
        "score": 0.5,
        "model_name": "aml-xgb",
        "model_version": "3",
        "is_candidate": False,
        "scored_ts_ms": 1_800_000_000_000,
    }
    plain = size(schema("score"), {**score_common, "values": [], "top_contribs": []})
    # one top_contribs entry: the longest feature name, a value and a contribution (all non-null)
    top = next(f for f in schema("score")["fields"] if f["name"] == "top_contribs")
    entry = {f["name"]: 0.123456 for f in top["type"]["items"]["fields"]}
    entry["feature"] = max(names, key=len)
    contribs = [dict(entry) for _ in range(5)]
    candidate = size(
        schema("score"),
        {**score_common, "is_candidate": True, "values": values, "top_contribs": contribs},
    )
    return {
        "n_features": len(names),
        "tx.features": features,
        "tx.scores_non_candidate": plain,
        "tx.scores_candidate": candidate,
    }


def measure_raw(
    day: str = "2022-09-05", next_day: str = "2022-09-06", owners: int = 2
) -> dict[str, Any]:
    """Real bytes of the replayer's rendering of one HI-Small day, per bank (key + value).
    `owners` 3 cuts the table into A, B and C as the M10 replays do (D87 b)."""
    from batch.spark import common
    from stream.replayer import catalog as catalog_mod
    from stream.replayer import replayer as rp

    class Sizing:
        def __init__(self) -> None:
            self.count: dict[str, int] = {}
            self.bytes: dict[str, int] = {}

        def produce(
            self, topic: str, key: bytes, value: bytes, headers: list[tuple[str, bytes]]
        ) -> None:
            self.count[topic] = self.count.get(topic, 0) + 1
            self.bytes[topic] = self.bytes.get(topic, 0) + len(key) + len(value)

        def flush(self) -> None:
            pass

    settings = catalog_mod.settings_from("jdbc")
    common.require_data_root()
    table = catalog_mod.load_raw_table("hi_small", settings)
    lo, hi = rp.parse_range(day, next_day)
    sink = Sizing()
    assert lo is not None and hi is not None
    rp.replay(table, sink, rp.Pacer.asap(), lo_ms=lo, hi_ms=hi, owners=owners)
    total = sum(sink.count.values())
    return {
        "owners": owners,
        "day": day,
        "messages": sink.count,
        "mean_key_plus_value_bytes": {t: sink.bytes[t] / sink.count[t] for t in sink.count},
        "share_of_messages": {t: sink.count[t] / total for t in sink.count},
    }


def record_sizes(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Disk bytes per record of every data topic, and each topic's share of the replay's records."""
    canonical_value = json.loads((ROOT / "results/M03/hi_small/risk_checks.json").read_text())[
        "avro_produce"
    ]["avro_message_bytes_mean"]
    hot_swap = json.loads((ROOT / "results/M05/hi_small/hot_swap.json").read_text())[
        "scorer_summary"
    ]
    candidate_share = hot_swap["candidates"] / hot_swap["scored"]
    av = avro_sizes()
    scores_value = (1 - candidate_share) * av["tx.scores_non_candidate"] + candidate_share * av[
        "tx.scores_candidate"
    ]
    per_record = {
        "tx.canonical": disk_bytes(canonical_value),
        "tx.features": disk_bytes(av["tx.features"]),
        "tx.scores": disk_bytes(scores_value),
    }
    share = dict(raw["share_of_messages"])
    for topic in raw["mean_key_plus_value_bytes"]:  # one per bank the sample has
        per_record[topic] = disk_bytes(raw["mean_key_plus_value_bytes"][topic], key_bytes=0)
    fraction = {"tx.canonical": 1.0, "tx.features": 1.0, "tx.scores": 1.0, **share}
    return {
        "per_record_disk_bytes": per_record,
        "fraction_of_replayed_records": fraction,
        "inputs": {
            "canonical_value_bytes_measured": canonical_value,
            "candidate_share_measured": candidate_share,
            "avro_upper_bounds_computed": av,
            "scores_value_bytes_blended": scores_value,
        },
    }


# --- the budget of a profile ---------------------------------------------------------------------


def profile_kafka(profile: str) -> dict[str, Any]:
    """The profile's Kafka values merged over the chart defaults (the keys this budget uses)."""
    base = yaml.safe_load((HELM / "kafka" / "values.yaml").read_text())
    over = yaml.safe_load((HELM / "profiles" / profile / "kafka.yaml").read_text()) or {}
    merged = {**base, **over}
    merged["partitions"] = {**base["partitions"], **over.get("partitions", {})}
    merged["storage"] = {**base["storage"], **over.get("storage", {})}
    return merged


def gib_of(size: str) -> int:
    assert size.endswith("Gi"), size
    return int(size[:-2]) * GIB


def budget(
    profile: str,
    per_record: Mapping[str, float],
    fraction: Mapping[str, float],
    bank_topics: Sequence[str] = BANK_TOPICS,
    canonical_partitions: int | None = None,
) -> dict[str, Any]:
    """retention.bytes per partition of every topic, and what the replay needs against what fits.

    Every broker holds a replica of every partition when replicas == replication factor (min12: 1
    and 1; q16/full24: 3 and 3), so one volume must hold one full copy of everything. The cap per
    partition is chosen so that every topic keeps the SAME number of records, N; N is what the
    volume allows. `bank_topics` are the banks' raw topics (each with the profile's raw partition
    count); `canonical_partitions` is what tx.canonical has when the banks' ranges need more than
    the profile's (the chart grows it to the end of the last bank's range, D57).
    """
    data_topics = (*bank_topics, *SHARED_TOPICS)
    k = profile_kafka(profile)
    parts = {
        **{t: k["partitions"]["raw"] for t in bank_topics},
        "tx.canonical": max(k["partitions"]["canonical"], canonical_partitions or 0),
        "tx.features": k["partitions"]["features"],
        "tx.scores": k["partitions"]["scores"],
        "tx.late": k["partitions"]["late"],
        "tx.dlq": k["partitions"]["dlq"],
    }
    assert k["replicas"] == k["replicationFactor"], "a broker must hold every partition"
    volume = gib_of(k["storage"]["size"])
    usable = volume * USABLE_FRACTION
    # a partition may exceed retention.bytes by up to one active segment before the next roll
    slack = sum(parts.values()) * SEGMENT_BYTES
    small = len(SMALL_TOPICS) * SMALL_TOPIC_CAP_BYTES
    room = usable - slack - small - INTERNAL_RESERVE_BYTES
    per_record_total = sum(fraction[t] * per_record[t] for t in data_topics)
    n_fit = int(room / per_record_total)
    caps = {
        t: int(n_fit * fraction[t] * per_record[t] / parts[t]) // MIB * MIB for t in data_topics
    } | {t: SMALL_TOPIC_CAP_BYTES for t in SMALL_TOPICS}
    worst = sum(parts[t] * (caps[t] + SEGMENT_BYTES) for t in parts)
    need_all = HI_LARGE_ROWS * per_record_total
    return {
        "volume_gib": volume // GIB,
        "usable_bytes": int(usable),
        "partitions": parts,
        "replicas": k["replicas"],
        "replication_factor": k["replicationFactor"],
        "retention_bytes_per_partition": caps,
        "segment_bytes": SEGMENT_BYTES,
        "worst_case_bytes_on_one_broker": worst,
        "worst_case_fits_the_volume": worst <= volume,
        "records_each_topic_keeps": n_fit,
        "share_of_hi_large_kept": round(n_fit / HI_LARGE_ROWS, 4),
        "bytes_one_copy_of_the_whole_replay_needs": int(need_all),
        "whole_replay_fits": need_all + slack + small + INTERNAL_RESERVE_BYTES <= usable,
        "volume_gib_that_would_hold_it": -(
            -int((need_all + slack + small + INTERNAL_RESERVE_BYTES) / USABLE_FRACTION) // GIB
        ),
    }


def retention_bytes(
    profile: str, per_record: Mapping[str, float], fraction: Mapping[str, float]
) -> dict[str, int]:
    return budget(profile, per_record, fraction)["retention_bytes_per_partition"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("cmd", choices=["measure", "table"])
    ap.add_argument(
        "--owners", type=int, choices=[2, 3], default=2,
        help="2: banks A and B -> results/M09 (D83); 3: A, B and C -> results/M14 (D101)",
    )  # fmt: skip
    args = ap.parse_args(argv)
    out = OUT_OWNERS3 if args.owners == 3 else OUT
    bank_topics = BANK_TOPICS_OWNERS3 if args.owners == 3 else BANK_TOPICS
    canonical = banks_mod.load().canonical_partitions() if args.owners == 3 else None
    from batch.spark import common

    if args.cmd == "table":
        doc = json.loads(out.read_text())
        for p, b in doc["profiles"].items():
            print(p, json.dumps(b["retention_bytes_per_partition"]))
        return 0
    raw = measure_raw(owners=args.owners)
    sizes = record_sizes(raw)
    doc = {
        "what": "Kafka disk budget of the HI-Large replay per EKS profile "
        f"({'D101, three banks' if args.owners == 3 else 'D83, two banks'}); "
        "sizes are uncompressed upper bounds",
        "owners": args.owners,
        "raw_sample": raw,
        **sizes,
        "assumptions": {
            "record_overhead_bytes": RECORD_OVERHEAD_BYTES,
            "key_bytes": KEY_BYTES,
            "usable_fraction_of_a_volume": USABLE_FRACTION,
            "internal_reserve_bytes": INTERNAL_RESERVE_BYTES,
            "segment_bytes": SEGMENT_BYTES,
            "small_topic_cap_bytes": SMALL_TOPIC_CAP_BYTES,
            "hi_large_rows": HI_LARGE_ROWS,
            "compression": "not applied (upper bound); Flink's sink sets none, "
            "the replayer and scorer use zstd",
        },
        "profiles": {
            p: budget(
                p,
                sizes["per_record_disk_bytes"],
                sizes["fraction_of_replayed_records"],
                bank_topics,
                canonical,
            )
            for p in EKS_PROFILES
        },
        **common.provenance(),
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n")
    print(f"wrote {out.relative_to(ROOT)}")
    for p, b in doc["profiles"].items():
        print(
            f"{p}: keeps {b['records_each_topic_keeps']:,} records per topic "
            f"({b['share_of_hi_large_kept']:.1%} of HI-Large); "
            f"whole replay fits: {b['whole_replay_fits']}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
