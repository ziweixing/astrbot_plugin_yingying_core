"""Keep the offline suite away from live databases and HTTP services."""

import sqlite3
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp
import httpx
import pytest


@pytest.fixture(autouse=True)
def offline_boundary(monkeypatch, tmp_path):
    """Allow SQLite only in the test directory and reject actual HTTP sends.

    Args:
        monkeypatch: Pytest patch lifetime manager.
        tmp_path: Explicit allowed database directory for this test.
    """
    connect = sqlite3.connect

    def local_connect(database, *args, **kwargs):
        if str(database) != ":memory:":
            if kwargs.get("uri"):
                uri = urlsplit(database)
                if uri.scheme != "file" or uri.netloc or uri.query != "mode=ro" or uri.fragment:
                    raise AssertionError("Offline tests only support local read-only database URIs")
                database_path = urllib.request.url2pathname(uri.path)
            else:
                database_path = database
            path = Path(database_path).resolve()
            if not path.is_relative_to(tmp_path.resolve()):
                raise AssertionError(
                    "Offline tests cannot open a database outside tmp_path"
                )
        return connect(database, *args, **kwargs)

    def no_http(*args, **kwargs):
        raise AssertionError("Offline tests cannot send HTTP requests")

    async def no_async_http(*args, **kwargs):
        raise AssertionError("Offline tests cannot send HTTP requests")

    monkeypatch.setattr(sqlite3, "connect", local_connect)
    monkeypatch.setattr(httpx.Client, "send", no_http)
    monkeypatch.setattr(httpx.AsyncClient, "send", no_async_http)
    monkeypatch.setattr(aiohttp.ClientSession, "_request", no_async_http)
    monkeypatch.setattr(urllib.request, "urlopen", no_http)
