"""The bank registry: `config/banks.yaml` (M10, D88).

    uv run python -m stream.banks check       # validate the registry against the mapping YAMLs
    uv run python -m stream.banks topics      # "raw <topic> <partitions> <retention_ms>" rows and
                                              # "canonical <partitions>" for infra/compose/topics.sh
    uv run python -m stream.banks services    # the compose connector services, one per bank

A new bank is an entry in the registry plus its mapping YAML. Everything that used to name banks A
and B (the topic script, `make connectors`) reads this file instead. The raw topic and the
`tx.canonical` partition range are read from the bank's mapping YAML, so they are stated once.
Nothing here depends on a bank's format.
"""

from __future__ import annotations

import argparse
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
REGISTRY_PATH = ROOT / "config" / "banks.yaml"
HOUR_MS = 3_600_000
_BANK_ID = re.compile(r"[A-Z][A-Z0-9]*")


class RegistryError(ValueError):
    """The registry (or a mapping it points at) is wrong. Raised before anything is started."""


@dataclass(frozen=True)
class BankEntry:
    bank_id: str
    mapping: Path
    raw_topic: str
    raw_partitions: int
    raw_retention_ms: int
    canonical_first: int | None
    canonical_count: int | None
    service: str
    metrics_port: int

    @property
    def canonical_end(self) -> int:
        """One past the last `tx.canonical` partition this bank writes (0 if it has no range)."""
        return (
            0
            if self.canonical_first is None
            else self.canonical_first + (self.canonical_count or 0)
        )


@dataclass(frozen=True)
class Registry:
    banks: dict[str, BankEntry]
    canonical_min_partitions: int

    def canonical_partitions(self) -> int:
        """What `tx.canonical` needs: the minimum, or the end of the last bank's range."""
        ends = (b.canonical_end for b in self.banks.values())
        return max(self.canonical_min_partitions, *ends)

    def topic_rows(self) -> list[tuple[str, int, int]]:
        """(topic, partitions, retention.ms) of each bank's raw topic."""
        return [(b.raw_topic, b.raw_partitions, b.raw_retention_ms) for b in self.banks.values()]


def _mapping_facts(path: Path) -> dict[str, Any]:
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(doc, dict) or "source" not in doc:
        raise RegistryError(f"{path}: not a bank mapping (no `source`)")
    out = (doc.get("output") or {}).get("canonical_partitions")
    return {
        "bank_id": str(doc.get("bank_id")),
        "topic": (doc["source"] or {}).get("topic"),
        "first": None if out is None else int(out["first"]),
        "count": None if out is None else int(out["count"]),
    }


def load(path: Path | str = REGISTRY_PATH, root: Path = ROOT) -> Registry:
    if not Path(path).is_file():
        raise RegistryError(f"{path} does not exist")
    doc = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(doc, dict) or not isinstance(doc.get("banks"), dict) or not doc["banks"]:
        raise RegistryError(f"{path}: needs a non-empty `banks:` mapping")
    unknown = set(doc) - {"banks", "canonical_topic"}
    if unknown:
        raise RegistryError(f"{path}: unknown top-level key(s) {sorted(unknown)}")
    banks: dict[str, BankEntry] = {}
    for bank_id, spec in doc["banks"].items():
        bank_id = str(bank_id)
        if not _BANK_ID.fullmatch(bank_id):
            raise RegistryError(f"bank id {bank_id!r}: use capital letters and digits")
        missing = {"mapping", "raw_partitions", "raw_retention_hours", "connector"} - set(
            spec or {}
        )
        if missing:
            raise RegistryError(f"bank {bank_id}: missing {sorted(missing)}")
        mapping = root / spec["mapping"]
        if not mapping.is_file():
            raise RegistryError(f"bank {bank_id}: mapping {spec['mapping']} does not exist")
        facts = _mapping_facts(mapping)
        if facts["bank_id"] != bank_id:
            raise RegistryError(
                f"bank {bank_id}: {spec['mapping']} says bank_id {facts['bank_id']!r}"
            )
        if not facts["topic"]:
            raise RegistryError(f"bank {bank_id}: {spec['mapping']} has no source.topic")
        banks[bank_id] = BankEntry(
            bank_id=bank_id,
            mapping=mapping,
            raw_topic=str(facts["topic"]),
            raw_partitions=int(spec["raw_partitions"]),
            raw_retention_ms=int(spec["raw_retention_hours"]) * HOUR_MS,
            canonical_first=facts["first"],
            canonical_count=facts["count"],
            service=str(spec["connector"]["service"]),
            metrics_port=int(spec["connector"]["metrics_port"]),
        )
    registry = Registry(
        banks=banks,
        canonical_min_partitions=int((doc.get("canonical_topic") or {}).get("min_partitions", 1)),
    )
    validate(registry)
    return registry


def validate(registry: Registry) -> None:
    """Things that would fail later and further from the cause (D57 layout, duplicate names)."""
    for field in ("raw_topic", "service", "metrics_port"):
        seen: dict[Any, str] = {}
        for b in registry.banks.values():
            value = getattr(b, field)
            if value in seen:
                raise RegistryError(
                    f"{field} {value!r} is used by banks {seen[value]} and {b.bank_id}"
                )
            seen[value] = b.bank_id
    ranges = sorted(
        (b.canonical_first, b.canonical_end, b.bank_id)
        for b in registry.banks.values()
        if b.canonical_first is not None
    )
    for (_, end, a), (first, _, b) in zip(ranges, ranges[1:], strict=False):
        if first < end:
            raise RegistryError(f"banks {a} and {b} write overlapping tx.canonical partitions")
    for b in registry.banks.values():
        if b.canonical_count and b.canonical_count % b.raw_partitions:
            raise RegistryError(
                f"bank {b.bank_id}: its range of {b.canonical_count} partitions must be a multiple "
                f"of its raw topic's {b.raw_partitions} (D57), or the order within the bank is lost"
            )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["check", "topics", "services"])
    parser.add_argument("--registry", type=Path, default=REGISTRY_PATH)
    args = parser.parse_args(argv)
    try:
        registry = load(args.registry)
    except RegistryError as exc:
        print(f"banks registry: {exc}")
        return 1
    if args.command == "topics":
        for name, partitions, retention in registry.topic_rows():
            print("raw", name, partitions, retention)
        print("canonical", registry.canonical_partitions())
    elif args.command == "services":
        print(" ".join(b.service for b in registry.banks.values()))
    else:
        print(
            f"banks registry ok: {', '.join(registry.banks)}; "
            f"tx.canonical needs {registry.canonical_partitions()} partitions"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
