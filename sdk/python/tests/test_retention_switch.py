from __future__ import annotations

import pytest

import cogniviumdb


@pytest.mark.parametrize("client", [cogniviumdb.Client, cogniviumdb.AsyncClient])
def test_switch_public_surface(client: type) -> None:
    assert hasattr(cogniviumdb, "RetentionSwitchRequest")
    assert hasattr(cogniviumdb, "RetentionSwitchLimits")
    assert hasattr(client, "activate_retention_generation")
    assert hasattr(client, "rollback_retention_generation")
