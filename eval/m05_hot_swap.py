"""M05 hot-swap demonstration -> results/M05/<ds>/hot_swap.json.

    uv run python -m eval.m05_hot_swap --ds hi_small [--rows 3000] [--other-version 5]

One run, two model versions, visible in `alerts.model_version`:
  1. a scratch alias `champion_demo` is pointed at the real champion (v3); the REAL `champion` alias
     is never touched;
  2. scorer and alert service start (own database, own topic prefix); a first set of real feature
     vectors is published and fully processed;
  3. the scratch alias is flipped to the other version (v5, the HI-Medium champion: a DIFFERENT
     booster, 348 early-stopped trees against 169; it is loaded with --allow-unattested because
     the provenance gate attests HI-Small models only; the file says so). v1 and v3 are the same
     booster (identical `save_raw` hash), so swapping to v1 could not tell a real swap from a
     relabel (review finding);
  4. after the scorer's poll interval a second set is published.
Checks: every score of set 1 names v3 and every score of set 2 names the other version; each equals
an OFFLINE score of that version's booster on the same vectors, bit for bit; set 2's scores are
NOT those the champion would have produced (so the model changed, not just the label); alerts per
model version.

The alert count differs between the versions because the thresholds in `bank_thresholds` were tuned
for v3's score scale (`config/thresholds_hi_small.yaml`, meta.model_version 3). That is a threshold
mismatch, not a statement about the other model.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

SCRATCH_ALIAS = "champion_demo"
FIRST_TX = 3_100_000  # inside the validation split (D17: val starts at index 3,047,007)


def read_scores(prefix: str, brokers: str, registry_url: str) -> list[dict]:
    """Every record of `<prefix>tx.scores` (read_committed), decoded."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

    from eval.m05_feed import ROOT
    from services.common import avro_wire
    from stream.settings import CLIENT_CONFIG

    schema = json.loads((ROOT / "contracts" / "score.avsc").read_text())
    dec = avro_wire.Decoder(avro_wire.ConfluentRegistry(registry_url), schema)
    topic = f"{prefix}tx.scores"
    c = Consumer(
        {
            "bootstrap.servers": brokers,
            **CLIENT_CONFIG,
            "group.id": f"read-{time.time_ns()}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
        }
    )
    parts = sorted(c.list_topics(topic, timeout=30).topics[topic].partitions)
    c.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
    out, pending = [], set(parts)
    try:
        while pending:
            for m in c.consume(5000, 1.0):
                e = m.error()
                if e is None:
                    out.append(dec.decode(m.value()))
                elif e.code() == KafkaError._PARTITION_EOF:
                    pending.discard(m.partition())
                else:
                    raise RuntimeError(str(e))
    finally:
        c.close()
    return out


def main(argv: list[str] | None = None) -> int:
    import mlflow
    import mlflow.xgboost
    import numpy as np
    import xgboost as xgb

    from batch.spark import common
    from eval import m05_feed
    from ml import registry
    from ops import pipeline, scratch
    from services.common import db, provenance, settings, thresholds
    from services.scorer import core
    from services.scorer.main import feature_names_for, mlflow_registry
    from stream.settings import BROKERS, SCHEMA_REGISTRY

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--rows", type=int, default=40000)
    p.add_argument("--other-version", default="5")
    p.add_argument("--poll-model-s", type=float, default=5.0)
    p.add_argument("--allow-dirty", action="store_true")
    p.add_argument("--out", type=Path)
    args = p.parse_args(argv)

    common.require_data_root()
    if common.git_dirty() and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")

    mlflow.set_tracking_uri(settings.MLFLOW_URI)
    client = mlflow.MlflowClient()
    champion = registry.resolve_version(client, args.ds)
    other = args.other_version
    bare_before = str(
        client.get_model_version_by_alias(registry.MODEL_NAME, registry.SCORER_ALIAS).version
    )
    client.get_model_version(registry.MODEL_NAME, other)  # raises if it does not exist
    run_id = f"hot{int(time.time())}"
    prefix = f"{run_id}."
    work = common.ROOT / "var" / "m05_hot_swap" / run_id
    att_file = work / "attestation.json"
    att = provenance.attest(
        args.ds, champion, settings.MLFLOW_URI
    )  # refuses an unreproducible model
    work.mkdir(parents=True, exist_ok=True)
    att_file.write_text(json.dumps({"versions": [att]}))

    n = args.rows
    rows_a = m05_feed.feature_rows(args.ds, FIRST_TX, FIRST_TX + n)
    rows_b = m05_feed.feature_rows(args.ds, FIRST_TX + n, FIRST_TX + 2 * n)

    topics = {f"{prefix}tx.features": 12, f"{prefix}tx.scores": 12, f"{prefix}tx.dlq": 1}
    scratch.create_topics(topics, BROKERS)
    client.set_registered_model_alias(registry.MODEL_NAME, SCRATCH_ALIAS, champion)
    procs = []
    doc: dict = {"dataset": args.ds, "run": run_id}
    try:
        with pipeline.scratch_database() as dbname:
            pool = db.service_pool(dbname=dbname)
            doc["thresholds_seeded"] = thresholds.seed_from_yaml(pool, args.ds, mode="f1_optimal")
            doc["thresholds"] = {
                b: {"value": t.value, "version": t.version}
                for b, t in thresholds.load(pool).items()
            }
            common_args = ["--topic-prefix", prefix, "--dbname", dbname]
            scorer_summary, alerts_summary = work / "scorer.json", work / "alerts.json"
            procs.append(
                pipeline.start_service(
                    "services.scorer.main",
                    [*common_args, "--alias", SCRATCH_ALIAS, "--attestation", str(att_file),
                     "--allow-unattested", other, "--poll-model-s", str(args.poll_model_s),
                     "--summary", str(scorer_summary)],
                    work / "scorer.log",
                )
            )  # fmt: skip
            procs.append(
                pipeline.start_service(
                    "services.alerts.main",
                    [
                        *common_args,
                        "--allow-threshold-model-mismatch",
                        "--summary",
                        str(alerts_summary),
                    ],
                    work / "alerts.log",
                )
            )
            time.sleep(10)

            def settle(expected_features: int) -> None:
                pipeline.wait_caught_up(
                    f"{prefix}tx.features", f"{prefix}scorer", BROKERS, 300, procs
                )
                pipeline.wait_caught_up(
                    f"{prefix}tx.scores", f"{prefix}alerts", BROKERS, 300, procs
                )

            m05_feed.publish(rows_a, prefix, BROKERS, SCHEMA_REGISTRY)
            settle(n)
            client.set_registered_model_alias(registry.MODEL_NAME, SCRATCH_ALIAS, other)
            doc["alias_flipped_at"] = time.time()
            time.sleep(args.poll_model_s + 4)  # past the scorer's poll interval
            m05_feed.publish(rows_b, prefix, BROKERS, SCHEMA_REGISTRY)
            settle(2 * n)

            scores = read_scores(prefix, BROKERS, SCHEMA_REGISTRY)
            by_tx = {s["tx_id"]: s for s in scores}
            ids_a = {r["tx_id"] for r in rows_a}
            ids_b = {r["tx_id"] for r in rows_b}
            doc["scores_on_topic"] = len(scores)
            doc["distinct_tx_ids"] = len(by_tx)
            doc["model_versions_of_set_1"] = sorted({by_tx[i]["model_version"] for i in ids_a})
            doc["model_versions_of_set_2"] = sorted({by_tx[i]["model_version"] for i in ids_b})

            # offline: score each set with its version's booster, compare bit for bit
            names = m05_feed.feature_names()
            _, load = mlflow_registry(SCRATCH_ALIAS, settings.MLFLOW_URI, feature_names_for)
            bundles = {champion: load(champion), other: load(other)}
            parity = {}
            for label, version, rows in (("set_1", champion, rows_a), ("set_2", other, rows_b)):
                # INDEPENDENT of core.score_batch: the booster's own predict on trees 0..best,
                # the way training tuned it and the evaluation scored it
                bundle = bundles[version]
                d = xgb.DMatrix(
                    core.matrix(rows, len(bundle.feature_names)),
                    feature_names=bundle.feature_names,
                    missing=np.nan,
                )
                ref = bundle.booster.predict(d, iteration_range=bundle.iteration_range)
                same = sum(
                    by_tx[r["tx_id"]]["score"] == float(v) for r, v in zip(rows, ref, strict=True)
                )
                parity[label] = {
                    "version": version, "rows": len(rows), "scores_equal_offline": same,
                    "best_iteration": bundle.best_iteration,
                    "trees_in_booster": bundle.booster.num_boosted_rounds(),
                }  # fmt: skip
            champ = bundles[champion]
            ref_c = champ.booster.predict(
                xgb.DMatrix(
                    core.matrix(rows_b, len(champ.feature_names)),
                    feature_names=champ.feature_names,
                    missing=np.nan,
                ),
                iteration_range=champ.iteration_range,
            )
            doc["set_2_scores_equal_to_the_champions_on_the_same_rows"] = sum(
                by_tx[r["tx_id"]]["score"] == float(v) for r, v in zip(rows_b, ref_c, strict=True)
            )
            doc["parity_with_offline_booster"] = parity
            doc["feature_names"] = len(names)

            with pool.connection() as conn:
                rows = conn.execute(
                    "SELECT model_version, threshold_version, count(*), min(score), max(score) "
                    "FROM alerts GROUP BY 1, 2 ORDER BY 1, 2"
                ).fetchall()
            doc["alerts_by_model_version"] = [
                {"model_version": mv, "threshold_version": tv, "alerts": c, "min_score": lo,
                 "max_score": hi}
                for mv, tv, c, lo, hi in rows
            ]  # fmt: skip
            pool.close()
    finally:
        for proc in reversed(procs):
            pipeline.stop_service(proc)
        try:
            client.delete_registered_model_alias(registry.MODEL_NAME, SCRATCH_ALIAS)
        except Exception as exc:  # noqa: BLE001
            doc["alias_cleanup_error"] = str(exc)[:200]
        scratch.delete_topics(list(topics), BROKERS)
    for name in ("scorer", "alerts"):
        f = work / f"{name}.json"
        if f.is_file():
            doc[f"{name}_summary"] = json.loads(f.read_text())
    doc["real_champion_alias_untouched"] = (
        registry.resolve_version(client, args.ds) == champion
        and str(
            client.get_model_version_by_alias(registry.MODEL_NAME, registry.SCORER_ALIAS).version
        )
        == bare_before
    )
    doc["note"] = (
        f"v{other} is the HI-Medium champion, loaded without the provenance gate (which attests "
        f"HI-Small models only). Its scores differ from v{champion}'s on the same rows (see "
        "set_2_scores_equal_to_the_champions_on_the_same_rows). Alert counts differ between "
        f"versions because the thresholds were tuned for v{champion}'s score scale and the sets "
        "are different transactions: a threshold mismatch, not a model effect."
    )
    doc["checks"] = {
        "set_1_all_version_" + champion: doc["model_versions_of_set_1"] == [champion],
        "set_2_all_version_" + other: doc["model_versions_of_set_2"] == [other],
        "every_tx_scored_once": doc["distinct_tx_ids"] == 2 * n and doc["scores_on_topic"] == 2 * n,
        "scores_equal_offline": all(
            v["scores_equal_offline"] == v["rows"]
            for v in doc["parity_with_offline_booster"].values()
        ),
        "real_champion_alias_untouched": doc["real_champion_alias_untouched"],
        "set_2_is_not_the_champions_scores": (
            doc["set_2_scores_equal_to_the_champions_on_the_same_rows"] < 0.01 * len(rows_b)
        ),
    }
    doc["passed"] = all(doc["checks"].values())
    doc.update(common.provenance())
    out = args.out or common.ROOT / "results" / "M05" / args.ds / "hot_swap.json"
    common.write_json(out, doc)
    print(f"wrote {out}: passed={doc['passed']} {doc['checks']}")
    return 0 if doc["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
