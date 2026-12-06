# Onboarding bank N by config

For someone who has not done it before. The aim: a new bank's records flow through the platform
(`tx.canonical`, features, scores, alerts) with **no change to any `.py`, `.java`, `.ts` or `.sql`
file**. If you find you need one, that is a *code change*: write it down (step 0) and keep going or
stop, but do not hide it. D87 (a) says what counts as which.

| Config (this runbook) | Code (count it) |
|---|---|
| the bank's mapping YAML in `connectors/banks/` | any edit to a `.py`, `.java`, `.ts`, `.tsx`, `.sql` file |
| `config/banks.yaml`, other `config/*.yaml` | any edit to `stream/connectors/engine.py` or what it imports |
| a compose service block, a Prometheus scrape target | a new mapping operation |
| creating or growing a Kafka topic | |

Generic operations (what a mapping can express) are documented in `connectors/README.md`. If you
want to know the bank's format in the platform's terms, read two existing mappings
(`connectors/banks/bank_a.yaml` CSV, `bank_b.yaml` JSON) next to a sample of the new bank's file.

## 0. Time it

```
uv run python -m ops.onboard_timer start --bank <ID>
uv run python -m ops.onboard_timer step "<what you are doing>"      # at each step below
uv run python -m ops.onboard_timer code-change "<what you edited>"  # the moment you edit code
uv run python -m ops.onboard_timer stop                              # writes results/M10/onboarding.json
```

`code-change --pause` also stops the clock until `uv run python -m ops.onboard_timer resume`.
Target: 60 minutes, 0 code changes. Screen-record it if you want the evidence (not committed).

## 1. Look at a sample
Get the bank's file (about 1,000 records). Decide:
- the **record shape** (CSV with a delimiter and columns, or JSON with paths);
- the **canonical fields** you must produce (`contracts/canonical_tx.avsc`; the list is also in any
  existing mapping's `fields:`);
- what in the file is **not** a canonical field and must be dropped (`source.ignore`). Free text
  never goes into a canonical field: nothing in the platform reads it, and nothing should.

A sample *file* may have a header line; the stream never does. Tell the check: `HEADER=1`.

## 2. Write the mapping
Create `connectors/banks/bank_<id lower>.yaml`: `bank_id`, `mapping_version`, `source`
(`topic: bank_<id lower>.raw`, the format, the columns), `fields` (in order: a field can refer to an
earlier one), `derive`, `validate`, `value_maps`, and `output.canonical_partitions` (step 4).
Use the operations in `connectors/README.md`; a typo in a key is a `ConfigError` at load, never a
silent default.

## 3. Check it without Kafka
```
make onboard-check BANK=<id lower> SAMPLE=<file> [HEADER=1] [JSON=results/...]
```
It prints the DLQ count and rate by error code, coverage per field, vocabulary the mapping does not
know yet (add it to `value_maps`, or ask the bank), unused columns, three mapped records, and the
first failures with their line numbers. Exit code 0 means 100% of the records mapped. Repeat until it
is 0. Error codes: `MALFORMED_RECORD` (shape or column count), `MISSING_FIELD`, `UNKNOWN_VALUE` (not
in a map or the currency list), `BAD_NUMBER`, `BAD_TIMESTAMP`, `TIMESTAMP_OUT_OF_RANGE`,
`NEGATIVE_AMOUNT` (zero is valid), `BAD_FORMAT` (an `extract` found no match; a `:` in a bank or
account), `INTERNAL_ERROR` (an engine bug: stop, that is a code finding).

## 4. Register the bank (config)
1. **`config/banks.yaml`**: add an entry (`mapping:`, `raw_partitions:`, `raw_retention_hours:`,
   `connector: {service, metrics_port}`). The raw topic and the partition range are read from your
   mapping; `python -m stream.banks check` validates the whole file.
2. **Partition range** in your mapping: `output: {canonical_partitions: {first, count}}`. Take the
   first free partition of `tx.canonical` (the registry check prints what is needed), and a
   `count` that is a multiple of the raw topic's partitions (D57: one bank per partition keeps its
   order, and a bank never mixes with another).
3. **Topics:** `make topics GROW=1`. It creates the raw topic and adds partitions to `tx.canonical`
   (never removes any; other drift still fails).
4. **Connector service:** copy a `connector-<x>` block in `infra/compose/docker-compose.yml`
   (service name and `--bank <ID>` and a free host port for metrics, as in the registry entry) and add
   `"<service>:8000"` to the connector targets in `infra/compose/prometheus.yml`. Then
   `make connectors` (it starts every registered bank; rebuilds the image so it contains your YAML).
5. **Schema registry:** nothing to do (the subject is shared; `make register-schemas` is idempotent).

## 5. The bank's threshold
A bank with no `bank_thresholds` row raises **no alerts**: its scores are counted as `no_threshold`
and skipped (by design). Seed one before the first replay:
- a threshold file of the shape of `config/thresholds_hi_small.yaml` (`meta`, `banks.<id>.budget.threshold`);
  `make budget-threshold` writes one from the champion's validation scores for a given split of
  banks, or copy the budget rule you want for a bank of similar volume;
- `make seed-thresholds MODE=budget FILE=<file> VERSION=<label>` (new `threshold_version`; rows are
  never edited). The scorer's swap guard still demands the threshold's `model_version` match the
  serving model.

## 6. Replay one day and look
Start the stack parts the replay needs (`make up`, the apps, Flink, the connectors), then
`make replay DS=hi_small FROM=<day> TO=<next day> ASAP=1` (add `OWNERS=3` where the bank is one of the
three-owner replays of M10). Check:
- the bank's connector: records in = records out, no DLQ (`curl -s localhost:<port>/metrics | grep -E 'records_|dlq'`,
  or `make onboard-check` on a larger sample);
- `tx.canonical` has records in the bank's partition range and only there;
- features and scores appear for the bank's accounts, and alerts for it exist once its threshold is
  seeded.

## 7. What can bite afterwards
- **Flink idleness.** With source idleness 0 (parity, chaos, golden and drift runs, D86) the
  watermark is the minimum over all partitions. Once `tx.canonical` has the new bank's partitions, a
  run on the live topics that leaves the bank out never advances. Replay every registered bank, or
  use scratch topics (`PREFIX=`).
- **Two-bank results.** The M08 chaos, golden-run and M04 skew harnesses list banks A and B in code;
  their results do not cover a third bank (`results/M10/onboarding_preaudit.json`, P17).
- **Rolling back:** remove the registry entry and the compose block; topics and partitions stay (Kafka
  cannot shrink them); the bank's thresholds stay as rows.

## 8. Write it up

> **Bank C was onboarded as a guided walkthrough, untimed** (D98): there is no `results/M10/onboarding.json` for it, and no minutes are claimed. The numbers in D98 are the owner's terminal observations plus the replay file named there. The timer above is for a run that is meant to be timed.
`uv run python -m ops.onboard_timer stop`, then read `results/M10/onboarding.json`: minutes per step,
total, the code changes and the platform fixes made before the clock. State the code-change count
whatever it is.
