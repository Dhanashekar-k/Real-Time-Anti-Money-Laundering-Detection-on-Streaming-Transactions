# P2-B01 owner cases (TEMPLATE, written by the scaffold, empty)

Owner: fill these in BEFORE implementing `ops/latency_model.py:predict_watermark_wait_ms` and
`ops/accounting.py:conservation`. `tests/unit/test_b01_owner_stubs.py` reads every fenced `json`
block that follows a heading `### latency_model: <id>` or `### conservation: <id>`; a block whose
`inputs` is `null` is an empty stub and is skipped. Change the signatures in the two stubs if the
cases need it, and update the test file's loader with them (the loader is ~20 lines).

## Format

`latency_model` case: `{"inputs": {"event_ts_ms": int, "partition_progress": [[wall_ms, max_event_ms], ...], "B_ms": int, "g_ms": float, "v": float}, "expected_ms": float, "tolerance_ms": float}`

`conservation` case: `{"inputs": {"offsets": [[boundary, partition, low, high], ...], "consumed": [[boundary, partition, next_offset], ...], "categories": [[boundary, partition, {"scored": n, "dlq": n, ...}], ...]}, "expected": [{"boundary": str, "partition": int, "in": int, "out": {...}, "residual": int}, ...]}`

## Cases

### latency_model: empty-1

```json
{"inputs": null, "expected_ms": null, "tolerance_ms": 0}
```

### latency_model: empty-2

```json
{"inputs": null, "expected_ms": null, "tolerance_ms": 0}
```

### conservation: empty-1

```json
{"inputs": null, "expected": null}
```

### conservation: empty-2 (an injected missing partition must give a non-zero residual or be reported)

```json
{"inputs": null, "expected": null}
```
