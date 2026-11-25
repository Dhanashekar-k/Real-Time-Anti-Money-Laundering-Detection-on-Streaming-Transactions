"""Account and bank aliasing before any prompt is built (M06 v2.1, D26).

Real account keys (`<bank>:<account>`) become `ACCT-n` and their bank codes `BANK-k`, numbered by
first appearance in the sequence the caller passes. Amounts, timestamps and tx ids are NOT aliased:
the model needs them and they identify no customer. The map is stored in `case_evidence` and never
leaves Postgres; `restore` is for showing a draft to the analyst with real ids (M07).
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

_ALIAS = re.compile(r"\b(?:ACCT|BANK)-\d+\b")


def bank_code(account_key: str) -> str:
    """The bank part of an account key: everything before the first colon."""
    bank, sep, _ = account_key.partition(":")
    if not sep or not bank:
        raise ValueError(f"account key {account_key!r} has no bank code before a colon")
    return bank


@dataclass(frozen=True)
class AliasMap:
    accounts: dict[str, str] = field(default_factory=dict)  # real account key -> "ACCT-n"
    banks: dict[str, str] = field(default_factory=dict)  # real bank code -> "BANK-k"

    def account(self, key: str) -> str:
        return self.accounts[key]

    def bank_of(self, account_key: str) -> str:
        return self.banks[bank_code(account_key)]

    def real_account(self, alias: str) -> str:
        return {a: k for k, a in self.accounts.items()}[alias]

    def real_bank(self, alias: str) -> str:
        return {a: k for k, a in self.banks.items()}[alias]

    def to_json(self) -> dict[str, Any]:
        return {"accounts": dict(self.accounts), "banks": dict(self.banks)}

    @classmethod
    def from_json(cls, doc: dict[str, Any]) -> AliasMap:
        return cls(accounts=dict(doc["accounts"]), banks=dict(doc["banks"]))

    def restore(self, text: str) -> str:
        """Replace every alias of this map in `text` by its real id; unknown aliases stay."""
        real = {a: k for k, a in self.accounts.items()} | {a: k for k, a in self.banks.items()}
        return _ALIAS.sub(lambda m: real.get(m.group(0), m.group(0)), text)


def build_alias_map(account_keys: Iterable[str]) -> AliasMap:
    """Number accounts and their banks by first appearance in `account_keys`."""
    accounts: dict[str, str] = {}
    banks: dict[str, str] = {}
    for key in account_keys:
        if key in accounts:
            continue
        accounts[key] = f"ACCT-{len(accounts) + 1}"
        bank = bank_code(key)
        if bank not in banks:
            banks[bank] = f"BANK-{len(banks) + 1}"
    return AliasMap(accounts=accounts, banks=banks)
