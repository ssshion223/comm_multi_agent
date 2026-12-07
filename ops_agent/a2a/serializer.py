from dataclasses import asdict
from typing import Any

from ..data_class import OpsSnapshot


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _jsonable(item)
            for key, item in value.items()
        }

    if isinstance(value, (set, frozenset)):
        return [
            _jsonable(item)
            for item in sorted(value)
        ]

    if isinstance(value, (list, tuple)):
        return [
            _jsonable(item)
            for item in value
        ]

    return value


def serialize(snapshot: OpsSnapshot) -> dict:
    return _jsonable(asdict(snapshot))
