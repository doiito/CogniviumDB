from __future__ import annotations

import pytest

import cogniviumdb


@pytest.mark.parametrize("client", [cogniviumdb.Client, cogniviumdb.AsyncClient])
def test_scrub_public_surface(client: type) -> None:
    assert hasattr(client, "scrub_retention_generation")
    assert hasattr(cogniviumdb, "RetentionInspectionLimits")
    assert hasattr(cogniviumdb, "RetentionScrubRequest")
    assert hasattr(cogniviumdb, "RetentionScrubResponse")
