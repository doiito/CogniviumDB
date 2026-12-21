from typing import Any

class SqlServiceStub:
    Execute: Any
    def __init__(self, channel: Any) -> None: ...

class SqlServiceServicer:
    def Execute(self, request: Any, context: Any) -> Any: ...

def add_SqlServiceServicer_to_server(servicer: Any, server: Any) -> None: ...
