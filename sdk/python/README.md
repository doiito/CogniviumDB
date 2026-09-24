# CogniviumDB Python SDK

Python 3.10+ synchronous and asynchronous clients for CogniviumDB HTTP/JSON protocol v1.

```python
from cogniviumdb import Client, ClientConfig

config = ClientConfig(
    base_url="https://db.example",
    bearer_token="read-from-a-secret-source",
)
with Client(config) as client:
    result = client.graph_rag(query="disk pressure", max_candidates=50)
```

For local development only, set `allow_insecure_loopback=True`. Mutating methods require an
explicit idempotency key. Clients do not retry or follow redirects. Use `AsyncClient` in an async
application; never share a client across a process fork.
