from __future__ import annotations

MINIMUM_BEARER_BYTES = 8
MAXIMUM_BEARER_BYTES = 16 * 1024


def is_bearer_credential(value: str) -> bool:
    """Return whether *value* is safe to place after the HTTP Bearer scheme."""
    if not MINIMUM_BEARER_BYTES <= len(value) <= MAXIMUM_BEARER_BYTES:
        return False
    return all(
        "a" <= character <= "z"
        or "A" <= character <= "Z"
        or "0" <= character <= "9"
        or character in "-._~+/"
        for character in value
    )
