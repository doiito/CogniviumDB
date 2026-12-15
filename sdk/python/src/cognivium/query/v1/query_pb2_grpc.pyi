from typing import Any

class QueryServiceStub:
    StreamPages: Any
    def __init__(self, channel: Any) -> None: ...

class QueryServiceServicer:
    def StreamPages(self, request: Any, context: Any) -> Any: ...

def add_QueryServiceServicer_to_server(servicer: Any, server: Any) -> None: ...
