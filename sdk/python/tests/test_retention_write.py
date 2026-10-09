from cogniviumdb import AsyncClient, Client


def test_management_surface_is_explicitly_available_on_sync_and_async_clients() -> None:
    for client in (Client, AsyncClient):
        for operation in ("register", "build", "fail"):
            assert callable(getattr(client, f"{operation}_retention_generation", None))
