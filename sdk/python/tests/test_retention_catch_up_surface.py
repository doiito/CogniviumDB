import pytest

from cogniviumdb import AsyncClient, Client


@pytest.mark.parametrize("client", [Client, AsyncClient])
def test_seven_catch_up_helpers_exist(client: type) -> None:
    for name in (
        "catch_up_retention_generation",
        "retention_catch_up_status",
        "advance_retention_catch_up_session",
        "activate_retention_catch_up_session",
        "rollback_retention_catch_up_session",
        "refresh_retention_catch_up_session",
        "cancel_retention_catch_up_session",
    ):
        assert hasattr(client, name)
