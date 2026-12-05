# Dead-code candidates (M11 step 6): a list, nothing deleted

Found 2026-12-05 by two checks. Each one is a candidate for the owner to confirm; a function that
only tests call, or that a human runs from a shell, is not dead.

1. **Module never referenced** by another file, the Makefile, a doc or a test (a script that
   greps every tracked text file for the module path/name):
   - `eval/m09_slice_groups.py`: a one-off helper for the HI-Large slice groups (its docstring has the
     only reference). Its output is in `results/M09/hi_large/slice_groups*.json`.
   - `scripts/ui_demo_db.py`: builds a demo database for the review UI during M10 B2. Nothing calls it
     now; `make demo` (M11) does not need it. Keep if the UI is demoed without the full pipeline.
   - `tools/prepublication_scan.py`: new in M11, run by hand (not dead).
2. **`vulture` at 100% confidence:** an unused variable `expected_features`
   (`eval/m05_hot_swap.py:167`) and `record_name` (`stream/connectors/run.py:381`).
3. **`vulture` at 60% (a function nobody calls by name; many are called by tests or by FastAPI
   decorators, so only the first group is a real candidate):**
   - Probably dead: `batch/spark/common.py:drop_namespace`, `batch/spark/eda.py:nearest_rank`,
     `eval/m04_parity.py:{merge_reports,load_flink_parquet,load_spark_features,id_chunks}`,
     `eval/m04_restart.py:{choose_kill_time,judge_run,kill_taskmanager}`,
     `eval/m04_skew.py:skew_stats`, `features/synthetic.py:check_currencies_are_in_the_spec`,
     `features/vectors.py:compute_vectors`, `ml/data.py:feature_matrix`,
     `ml/drift_baseline.py:build_baseline`, `ml/train.py:make_matrices_from_iterators`,
     `ops/kafka_disk_budget.py:retention_bytes`.
   - Not dead (framework entry points): `services/api/app.py:{healthz,prometheus,get_case}`.
   - `services/agent/aliasing.py:{real_account,real_bank,restore}`: the reverse mapping. Unused by
     the pipeline on purpose (no real id comes back from the model); delete only if the privacy
     claim does not need the test that exercises it. `features/reference.py:Entry` is OWNER: human code.
4. **Cut features that still have scaffolding (D72):**
   - `airflow/dags/` is an empty directory, the `airflow` service in `infra/compose/docker-compose.yml`
     (profile `orchestration`) and the `make airflow` stub (exits 1). Loops 2-4 and the nightly
     schedule were cut. Decide: delete all three, or keep them as "not built" with the README saying so.
   - `Makefile` stubs: `airflow`, `demo-full` is added by M11; no other stubs remain after M11.
5. **Not code, but check before going public:** `manual/` (the build manual), `docs/numbers.md`
   and `docs/incidents.md`; see the owner-decision list in the final report.

## Resolved on 2026-12-05 (branch m11-polish)
- Removed: `eval/m09_slice_groups.py` and `scripts/ui_demo_db.py` (nothing imported or called them),
  `airflow/dags/`, the `airflow` compose service and its database, `make airflow` (D72).
- Moved out of the tree: `manual/06_interview_and_resume.md` (now in the gitignored `private/`).
- Renamed: `docs/resume_numbers.md` -> `docs/numbers.md`.
- Still open: the `vulture` list in item 3 (functions only tests or a person call).
