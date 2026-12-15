from __future__ import annotations

import ipaddress
from urllib.request import getproxies


def environment_proxy_routes() -> dict[str, str | None]:
    """Translate standard proxy settings into HTTPX's public URL mount syntax."""
    settings = getproxies()
    bypass = [host.strip() for host in settings.get("no", "").split(",")]
    if "*" in bypass:
        return {}
    routes: dict[str, str | None] = {}
    for scheme in ("http", "https", "all"):
        value = settings.get(scheme)
        if value:
            routes[scheme + "://"] = value if "://" in value else "http://" + value
    for host in filter(None, bypass):
        if "://" in host:
            routes[host] = None
            continue
        try:
            address = ipaddress.ip_address(host.split("/")[0])
        except ValueError:
            pattern = host if host.lower() == "localhost" else "*" + host
        else:
            pattern = "[" + host + "]" if address.version == 6 else host
        routes["all://" + pattern] = None
    return routes
