"""Tests for RedfishClient SSL setup and timeout diagnostics."""
import asyncio
import ssl
import threading
from unittest.mock import patch

import pytest

from custom_components.dell_idrac_fan_control.redfish import (
    RedfishClient,
    RedfishError,
)


async def test_ssl_context_built_in_executor_insecure():
    client = RedfishClient("idrac1", allow_insecure_tls=True)
    main = threading.get_ident()
    seen = []
    real = ssl.create_default_context

    def spy(*a, **k):
        seen.append(threading.get_ident())
        return real(*a, **k)

    with patch("ssl.create_default_context", spy):
        session = await client._ensure_session()
    try:
        assert seen and seen[0] != main
        assert client._ssl.verify_mode == ssl.CERT_NONE
        assert client._ssl.check_hostname is False
    finally:
        await client.close()
    assert session.closed


async def test_verification_preserved_when_secure():
    client = RedfishClient("idrac1", allow_insecure_tls=False)
    await client._ensure_session()
    try:
        assert client._ssl.verify_mode == ssl.CERT_REQUIRED
        assert client._ssl.check_hostname is True
    finally:
        await client.close()


async def test_timeout_message_identifies_host_and_path():
    client = RedfishClient("idrac1", port=8443, timeout=3)

    class Boom:
        async def __aenter__(self):
            raise TimeoutError

        async def __aexit__(self, *a):
            return False

    class FakeSession:
        def get(self, *a, **k):
            return Boom()

    async def fake_session():
        return FakeSession()

    client._ensure_session = fake_session
    with pytest.raises(RedfishError) as err:
        await client._request_json("Systems/1", "System")
    msg = str(err.value)
    assert "idrac1:8443" in msg and "Systems/1" in msg and "3s" in msg


async def test_cancellation_is_not_swallowed():
    client = RedfishClient("idrac1")

    class Hang:
        async def __aenter__(self):
            await asyncio.sleep(60)

        async def __aexit__(self, *a):
            return False

    class FakeSession:
        def get(self, *a, **k):
            return Hang()

    async def fake_session():
        return FakeSession()

    client._ensure_session = fake_session
    task = asyncio.create_task(client._request_json("x", "X"))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
