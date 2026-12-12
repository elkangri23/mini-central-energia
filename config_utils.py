"""Shared validation helpers for service configuration and JSON input."""

from __future__ import annotations

import math
import os
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def reject_duplicate_json_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"clave JSON duplicada: {key}")
        result[key] = value
    return result


def integer_env(name: str, default: str) -> int:
    try:
        return int(os.getenv(name, default))
    except ValueError as error:
        raise ValueError(f"{name} debe ser un entero") from error


def finite_env_float(name: str, default: str) -> float:
    try:
        value = float(os.getenv(name, default))
    except ValueError as error:
        raise ValueError(f"{name} debe ser un número") from error
    if not math.isfinite(value):
        raise ValueError(f"{name} debe ser un número finito")
    return value


def bounded_env_float(name: str, default: str, minimum: float, maximum: float) -> float:
    value = finite_env_float(name, default)
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} debe estar entre {minimum:g} y {maximum:g}")
    return value


def bounded_env_int(name: str, default: str, minimum: int, maximum: int) -> int:
    try:
        value = integer_env(name, default)
    except ValueError as error:
        raise ValueError(f"{name} debe ser un entero entre {minimum} y {maximum}") from error
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} debe ser un entero entre {minimum} y {maximum}")
    return value


def timezone_env(name: str, default: str) -> ZoneInfo:
    value = os.getenv(name, default)
    try:
        return ZoneInfo(value)
    except (ValueError, ZoneInfoNotFoundError) as error:
        raise ValueError(f"{name} debe ser un identificador de zona horaria válido") from error
