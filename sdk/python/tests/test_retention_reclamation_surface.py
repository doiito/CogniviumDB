import pytest

from cogniviumdb import AsyncClient, Client


@pytest.mark.parametrize("client", [Client, AsyncClient])
def test_reclamation_helpers_exist(client: type) -> None:
    for name in (
        "plan_retention_reclamation",
        "reclaim_retention_generations",
        "discard_failed_retention_generations",
    ):
        assert hasattr(client, name)
