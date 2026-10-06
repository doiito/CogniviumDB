from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from typing import Any, TypeVar, cast

from .errors import ProtocolError

Result = TypeVar("Result")
EnumValue = TypeVar("EnumValue", bound=str)
MAX_U64 = (1 << 64) - 1


def _required(value: Mapping[str, Any], name: str, path: str) -> Any:
    if name not in value:
        raise _invalid(f"{path}.{name} is required")
    return value[name]


def _object(value: Any, path: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
        raise _invalid(f"{path} must be an object")
    return cast(Mapping[str, Any], value)


def _array(value: Mapping[str, Any], name: str, path: str) -> Sequence[Any]:
    result = _required(value, name, path)
    if not isinstance(result, Sequence) or isinstance(result, (str, bytes, bytearray)):
        raise _invalid(f"{path}.{name} must be an array")
    return result


def _string(value: Mapping[str, Any], name: str, path: str, *, allow_empty: bool = False) -> str:
    return _string_value(_required(value, name, path), f"{path}.{name}", allow_empty)


def _string_value(value: Any, path: str, allow_empty: bool = False) -> str:
    if not isinstance(value, str) or (not allow_empty and not value):
        raise _invalid(f"{path} must be {'a' if allow_empty else 'a non-empty'} string")
    return value


def _nullable_string(value: Mapping[str, Any], name: str, path: str) -> str | None:
    result = _required(value, name, path)
    return None if result is None else _string_value(result, f"{path}.{name}")


def _integer(value: Mapping[str, Any], name: str, path: str) -> int:
    return _integer_value(_required(value, name, path), f"{path}.{name}")


def _integer_value(value: Any, path: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise _invalid(f"{path} must be an integer")
    return int(value)


def _uint(value: Mapping[str, Any], name: str, path: str) -> int:
    result = _integer(value, name, path)
    if not 0 <= result <= MAX_U64:
        raise _invalid(f"{path}.{name} must be a u64")
    return result


def _nullable_integer(value: Mapping[str, Any], name: str, path: str) -> int | None:
    result = _required(value, name, path)
    return None if result is None else _integer_value(result, f"{path}.{name}")


def _nullable_uint(value: Mapping[str, Any], name: str, path: str) -> int | None:
    result = _required(value, name, path)
    if result is None:
        return None
    parsed = _integer_value(result, f"{path}.{name}")
    if not 0 <= parsed <= MAX_U64:
        raise _invalid(f"{path}.{name} must be a u64")
    return parsed


def _finite(value: Mapping[str, Any], name: str, path: str) -> float:
    return _finite_value(_required(value, name, path), f"{path}.{name}")


def _finite_value(value: Any, path: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _invalid(f"{path} must be a finite number")
    parsed = float(value)
    if not math.isfinite(parsed):
        raise _invalid(f"{path} must be a finite number")
    return parsed


def _finite_tuple(value: Mapping[str, Any], name: str, path: str) -> tuple[float, ...]:
    return tuple(
        _finite_value(item, f"{path}.{name}[{index}]")
        for index, item in enumerate(_array(value, name, path))
    )


def _string_tuple(value: Mapping[str, Any], name: str, path: str) -> tuple[str, ...]:
    return tuple(
        _string_value(item, f"{path}.{name}[{index}]")
        for index, item in enumerate(_array(value, name, path))
    )


def _boolean(value: Mapping[str, Any], name: str, path: str) -> bool:
    result = _required(value, name, path)
    if not isinstance(result, bool):
        raise _invalid(f"{path}.{name} must be a boolean")
    return result


def _enum(
    value: Mapping[str, Any],
    name: str,
    path: str,
    allowed: tuple[EnumValue, ...],
) -> EnumValue:
    result = _string(value, name, path)
    if result not in allowed:
        raise _invalid(f"{path}.{name} has an unsupported value")
    return cast(EnumValue, result)


def _invalid(message: str) -> ProtocolError:
    return ProtocolError(f"invalid SDK response: {message}")


def _optional(
    item: Mapping[str, Any], name: str, path: str, parse: Callable[[Any, str], Result]
) -> Result | None:
    value = item.get(name)
    return None if value is None else parse(value, f"{path}.{name}")


def _i64_value(value: Any, path: str) -> int:
    result = _integer_value(value, path)
    if not -(1 << 63) <= result < (1 << 63):
        raise _invalid(f"{path} must be an i64")
    return result


def _i64(item: Mapping[str, Any], name: str, path: str) -> int:
    return _i64_value(_required(item, name, path), f"{path}.{name}")


def _u32(item: Mapping[str, Any], name: str, path: str) -> int:
    result = _integer(item, name, path)
    if not 0 <= result < (1 << 32):
        raise _invalid(f"{path}.{name} must be a u32")
    return result
