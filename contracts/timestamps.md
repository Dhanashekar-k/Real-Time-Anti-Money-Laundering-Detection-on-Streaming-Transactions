# Pipeline timestamps

Every stamp is wall-clock epoch milliseconds (UTC) taken by the component that sets it, in that
component's own process. Locally everything runs on one host, so the stamps share one clock; in the
cloud they are taken on different nodes and a difference between two stamps carries NTP skew
(not measured here). `event_ts_ms` is not a stamp: it is the transaction's event time from the data.

The stamps travel in the records: `replay_emit_ts_ms` as a Kafka header on `bank_*.raw`, then as a
field of `tx.canonical` (`canonical_tx.avsc`), `tx.features` (`feature_vector.avsc`), `tx.scores`
(`score.avsc`) and the `alerts` table (`postgres_schema.sql`). Each row below was read against the
code on branch `v2` (HEAD `4fee826` + B01) and quotes the line that sets it.

| stamp | component | pipeline point | clock | before / after commit |
|---|---|---|---|---|
| `replay_emit_ts_ms` | replayer (`stream/replayer/replayer.py:397`) | immediately before `sink.produce(...)` of the bank's native record to `bank_*.raw`, after `pacer.wait` | `time.time_ns() // 1_000_000` (`_wall_ms`, `replayer.py:299`) | **Before.** Idempotent, non-transactional producer (`PRODUCER_CONFIG`, `acks=all`, `linger.ms=5`): the record is visible once acked, so the stamp precedes visibility by the linger and the ack. Carried as header `replay_emit_ts_ms`. |
| `connector_ts_ms` | connector runner (`stream/connectors/run.py:305`) | after the raw record is decoded and mapped, immediately before the canonical record is produced to `tx.canonical`. `replay_emit_ts_ms` is copied from the raw header on the line above (`run.py:304`). | `time.time_ns() // 1_000_000` (`run.py:239`, injectable `now_ms`) | **Before.** Same idempotent, non-transactional producer: visible once acked. The consumer offset on `bank_*.raw` is committed after delivery, not before the stamp. |
| `features_ts_ms` | Flink `JoinHalvesFunction` (`stream/flink-features/src/main/java/com/streamaml/features/JoinHalvesFunction.java:85`) | in `processElement`, when the SECOND of the two per-account halves (OUT, IN) of a transaction arrives and the `FeatureVector` is emitted. The halves are emitted upstream when the watermark passes the transaction's `event_ts_ms` (per the `JoinHalvesFunction` header comment), so the **watermark wait** is in the gap before this stamp. The event-time timer registered at `:50` is only the orphan cleanup (`onTimer`) and never sets the stamp. | `System.currentTimeMillis()` in the TaskManager | **Before.** `tx.features` is written by a transactional (EOS) or non-transactional (ALO) Kafka sink (OWNER block in `FeatureJob`). In EOS mode a record becomes visible to a `read_committed` reader only when the checkpoint that contains it completes, so the checkpoint wait is NOT in `features_ts_ms` but in the next gap. |
| `scorer_recv_ts_ms` (new, B01.2) | scorer service (captured at `services/scorer/service.py:107` as `recv_ms = now_ms()` right after the consume loop and the empty-poll return; written at `services/scorer/core.py:187`) | the time the `consumer.consume(BATCH, POLL_S)` call returned the batch, so one value per polled batch | `int(time.time() * 1000)` (`now_ms` of `run_once`). Not stamped for an empty poll (nothing to score). | **After** the record became visible to the `read_committed` consumer (after the Flink commit), **before** decode, thresholds lookup, inference and the produce to `tx.scores`. Caveat: it is the time `consume()` RETURNED, not the time librdkafka fetched the record. A record can have been in the client queue for up to the poll timeout (`POLL_S`) while `consume()` filled its batch, so `scorer_recv_ts_ms` is an upper bound of the true receive time. Record `POLL_S` with every run. |
| `scored_ts_ms` | scorer service (`services/scorer/core.py:188`, value passed by `services/scorer/service.py:117` as `now_ms()`) | evaluated as the ARGUMENT of `core.score_batch(...)`: after decode and spec check, **before** inference and SHAP. It is the time scoring started, not the time it ended. | `int(time.time() * 1000)` | **Before.** Same idempotent, non-transactional producer as above; offsets are committed after all deliveries (`service.py`, `consumer.commit`). The cost of inference is therefore in the gap to `alert_ts_ms`, not to `scored_ts_ms`. |
| `alert_ts_ms`, `latency_ms` | alert service (`services/alerts/core.py:135-136`, value passed by `services/alerts/loop.py:52`) | one value per polled batch, taken before the batch's database transaction. Only records at or above their bank's threshold get a row; every other scored record has no `alert_ts_ms`. `latency_ms = alert_ts_ms - replay_emit_ts_ms` (`core.py:136`), `NULL` when there is no replay stamp. | `int(time.time() * 1000)` | **Before** the Postgres `COMMIT` (`loop.py`: `conn.transaction()` closes after `process_batch` returns) and before the offsets are committed. The alert is visible to the API only after the commit, so `alert_ts_ms` understates the time to visibility by the insert and commit. |

## What a gap between two stamps contains

| gap | contains |
|---|---|
| `connector_ts_ms - replay_emit_ts_ms` | producer linger and ack on `bank_*.raw`, broker, connector fetch and map |
| `features_ts_ms - connector_ts_ms` | `tx.canonical` produce and fetch, Flink source, the **watermark wait** (event-time timer), half join |
| `scorer_recv_ts_ms - features_ts_ms` | the sink's **commit wait** (EOS: up to one checkpoint interval; ALO: about the producer linger), broker, the scorer's poll (up to `POLL_S`) |
| `scored_ts_ms - scorer_recv_ts_ms` | decode, thresholds, spec check, batch assembly. NOT inference (taken before it) |
| `alert_ts_ms - scored_ts_ms` | inference and SHAP, produce and flush of `tx.scores`, the alert service's fetch (`read_committed`, poll), threshold filter |

`ops/latency_fit.py` reports the first two gaps against the model's prediction and the third and
fourth as distributions; `ops/latency_table.py` produces the per-record rows (columns of
`results/V2/b01/<run>/latency.parquet`).
