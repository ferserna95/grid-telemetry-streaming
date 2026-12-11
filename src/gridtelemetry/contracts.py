"""Data contracts: the JSON Schemas every message must satisfy before it is published or processed."""

from __future__ import annotations

import json
from functools import lru_cache
from importlib import resources

from jsonschema import Draft202012Validator

SCHEMAS = {"telemetry": "telemetry.schema.json", "ground-truth": "ground_truth.schema.json"}


@lru_cache
def validator(kind: str) -> Draft202012Validator:
    text = resources.files("gridtelemetry.schemas").joinpath(SCHEMAS[kind]).read_text(encoding="utf-8")
    schema = json.loads(text)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def errors(kind: str, record: dict) -> list[str]:
    """Every way ``record`` breaks the contract, as short readable strings (empty list = valid)."""
    out = []
    for e in sorted(validator(kind).iter_errors(record), key=lambda e: list(e.path)):
        where = "/".join(str(p) for p in e.path) or "(root)"
        out.append(f"{where}: {e.message}")
    return out


class ContractError(ValueError):
    pass


def check(kind: str, record: dict) -> dict:
    problems = errors(kind, record)
    if problems:
        raise ContractError(f"{kind} message breaks its contract: {'; '.join(problems[:3])}")
    return record
