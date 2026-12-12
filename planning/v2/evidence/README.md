# Evidence from the V1 audit (2026-12-11)

Two bounded, read-only analyses. Neither reads a label, runs a model, or touches a V1 file. Both ran against the repository at `18d78f3`.

## 1. The latency tail is the event-time watermark wait

- Script: `h1_watermark_wait_model.py` · Output: `h1_watermark_wait_model.out.json`
- Inputs: the timestamp column of `HI-Small_Trans.csv` (no other column is parsed) and `results/M05/hi_small/latency_matrix.json`.
- Run: `python3 h1_watermark_wait_model.py <path>/HI-Small_Trans.csv results/M05/hi_small/latency_matrix.json`

Model, with no fitted parameter: the Flink job releases a leg stamped at minute *m* when it has read a record stamped *m* + 3 minutes (a 120 s out-of-orderness bound, plus one millisecond, on minute-resolution timestamps). The latency cells replay the first 1,080,000 transactions at a fixed message rate, so the wall-clock wait for an alerted transaction is the number of messages between it and the first one stamped three minutes later, divided by the achieved rate.

| ms | p50 | p95 | p99 | max |
|---|---|---|---|---|
| Predicted (3-minute wait) | 398 | 6,998 | 8,512 | 8,794 |
| Predicted (2-minute wait, for contrast) | 245 | 3,930 | 5,490 | 5,760 |
| Measured connector → features, EOS 1 s | 776 | 7,602 | 9,530 | 9,751 |
| Measured, EOS 5 s | 534 | 7,628 | 8,571 | 8,725 |
| Measured, EOS 10 s | 1,082 | 6,752 | 8,712 | 9,775 |
| Measured, ALO 5 s | 1,164 | 6,791 | 8,736 | 8,794 |

Why the tail exists: the median event-minute in the replayed prefix holds 559 messages, but the first thirty event-minutes of 2022-09-01 hold about 11,000 each, so three of them take about nine seconds to replay at 3,600 messages a second.

Limits: per-alert latencies are not stored in the JSON, so percentiles are compared, not pairs. Cross-partition watermark skew is ignored. The roadmap's experiment E-B1 tests the model per record.

## 2. The at-least-once loss (decision D58) is two whole output partitions

- Script: `d58_partition_alignment.py` · Output: `d58_partition_alignment.out.txt`
- Inputs: the ten missing and ten duplicated transaction ids recorded in `results/M04/hi_small/restart.json` (typed into the script).

The feature sink keys each record by its transaction id as text; the scratch output topic has 12 partitions (`ops/scratch.py`). Under Kafka's default partitioner (murmur2 of the key bytes, made positive, modulo the partition count), all ten recorded missing ids fall in partitions 3 and 6, and none of the 25 ids in 0–34 that were present does. The run lost 311,528 of 1,869,370 rows: 16.665%, which is 2/12.

Reading: the loss is aligned to Kafka partitions of the output topic. A Flink subtask writes to every partition, so this cannot be a lost subtask; the cause is in the producer, the broker, or the harness that read the topic. The roadmap's experiment E-B3 separates those.

Limit: only ten missing ids were recorded, and the original topic was deleted.
