from contextlib import AbstractAsyncContextManager, nullcontext

import httpx


def open_client(http: httpx.AsyncClient | None) -> AbstractAsyncContextManager[httpx.AsyncClient]:
    """The injected client (tests) left open, or a new client closed on exit."""
    return nullcontext(http) if http is not None else httpx.AsyncClient()
