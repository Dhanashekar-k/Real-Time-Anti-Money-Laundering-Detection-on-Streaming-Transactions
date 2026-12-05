"""The banks of the Helm charts, read from `config/banks.yaml` (M14, P18 of the M10 audit).

The charts used to name banks A and B (the Kafka topics, the connector Deployments, the replayer
Jobs). Now `infra/helm/releases.yaml` marks the releases that need the banks (`banks: true`) and
`ops/cloud_scale.py:helm_install_args` passes this module's list as `--set-json banks=...`. A bank
registered in `config/banks.yaml` (its mapping YAML under `connectors/banks/` and an entry) then
appears on Kubernetes with no chart edit: a raw topic, a connector Deployment, a replayer Job, and
`tx.canonical` grown to the end of its partition range.

    python -m ops.helm_banks          # print the values the releases get

What the charts get per bank: `id`, `rawTopic` (the mapping's `source.topic`), and the bank's
`tx.canonical` range (`canonicalFirst`, `canonicalCount`, D57). The raw topic's partition count is
NOT the registry's `raw_partitions` (that is the local compose topic, 6): on Kubernetes it is the
kafka chart's `partitions.raw` (D83, one connector Pod per bank); the chart refuses a range that is
not a multiple of it. The replayer decides a row's bank from the sender's bank code (`--owners N`,
D87 b), which exists for 2 and 3 banks named A, B, C; `replay_owners` says which, or why not.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from stream import banks as registry_mod
from stream.replayer import owners as owners_mod

# the pipeline's topics that are not a bank's raw topic (the order of D84's offsets record)
PIPELINE_TOPICS = ("tx.canonical", "tx.features", "tx.scores", "tx.late", "tx.dlq")


def bank_values(registry: registry_mod.Registry | None = None) -> list[dict[str, Any]]:
    """The chart values `banks`: one entry per registered bank, in the registry's order."""
    registry = registry or registry_mod.load()
    return [
        {
            "id": b.bank_id,
            "rawTopic": b.raw_topic,
            "canonicalFirst": b.canonical_first,
            "canonicalCount": b.canonical_count,
        }
        for b in registry.banks.values()
    ]


def replay_owners(registry: registry_mod.Registry | None = None) -> int:
    """`--owners` for the replayer Jobs: the number of banks. Raises when the replayer cannot cut
    the table into exactly these banks (it supports 2 and 3, named A, B, C)."""
    registry = registry or registry_mod.load()
    ids = tuple(registry.banks)
    n = len(ids)
    if n not in owners_mod.SUPPORTED or ids != owners_mod.bank_names(n):
        raise ValueError(
            f"the replayer can replay {owners_mod.SUPPORTED} banks named "
            f"{', '.join(owners_mod.bank_names(max(owners_mod.SUPPORTED)))} in this order; "
            f"config/banks.yaml has {', '.join(ids)}. Deploying is fine, replaying it is not "
            "(stream/replayer/owners.py)"
        )
    return n


def replay_topics(registry: registry_mod.Registry | None = None) -> tuple[str, ...]:
    """The topics a replay's offsets are recorded for (D84): the raw topics, then the pipeline's."""
    registry = registry or registry_mod.load()
    return tuple(b.raw_topic for b in registry.banks.values()) + PIPELINE_TOPICS


def set_json(registry: registry_mod.Registry | None = None) -> str:
    """The `--set-json` argument: `banks=[...]` with no spaces (one shell word)."""
    return "banks=" + json.dumps(bank_values(registry), separators=(",", ":"))


def main(argv: list[str] | None = None) -> int:
    path = Path(registry_mod.REGISTRY_PATH)
    try:
        registry = registry_mod.load(path)
    except registry_mod.RegistryError as exc:
        print(f"banks registry: {exc}")
        return 1
    print(json.dumps(bank_values(registry), indent=2))
    try:
        print(f"replayer --owners {replay_owners(registry)}")
    except ValueError as exc:
        print(f"replayer: {exc}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
