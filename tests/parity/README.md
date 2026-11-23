# tests/parity/

Spark vs Flink feature parity and the restart test (M4). Both run the feature job BOUNDED (D18): the
input topic is filled first (replayer + the two real connectors, scratch topics with a prefix, the
compose connectors stopped), then the job reads up to the latest offsets and finishes by itself, with
idleness off.

- `run_parity.py` (`make parity DS=hi_small [PACING=asap|rate:N|speedup:S] [IDLE_ABLATION=10000]`):
  compares every feature of every row with `features_tx` in tx_id ranges. The gate is D56: every row
  fully equal, bit for bit; no missing, extra or duplicate `tx_id`; late and orphans 0. Writes
  `results/M04/<ds>/parity.json`, also when it fails (with the reason).
- `run_restart.py` (`make restart-test DS=hi_small [RUNS=5]`): a clean baseline run, then runs where the
  TaskManager is killed at a random point of the baseline's duration. 5 EOS runs must each show every
  input exactly once under `read_committed`, values equal to the baseline's, and a real restore from a
  checkpoint; ALO runs record their duplicates. Writes `results/M04/<ds>/restart.json`.
- `preflight/` and `eval/m04_*.py`: the P1 measurements (skew, EOS probe, state size). Their results
  are `results/M04/hi_small/preflight_*.json` and `skew_after_repartition.json`.

Needs: `make up`, the SSD, `make flink-build`, a clean working tree (D46; `--allow-dirty` is written into
the result), and the compose change applied (the jar mount; a recreated JobManager and TaskManager).
After `mvn clean` the bind mount of `target/` can go stale: recreate the JobManager
(`ops/flink_job.py` says so when it cannot see the jar).

STATUS: written and unit-tested (tests/unit/test_parity_compare.py, test_restart_plan.py,
test_flink_job_ops.py, test_scratch_ops.py); NOT yet run against a job, because the job's human-owned
bodies are still TODO. The REST metric ids of the operator counters (`late_legs`, `orphan_halves`,
`duplicates_dropped`) and the checkpoint counts of a finished job have not been seen on a live job.
