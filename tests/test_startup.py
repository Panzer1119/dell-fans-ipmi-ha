"""Mocked tests for startup request flow and IPMI degraded mode (no network)."""
import asyncio
import logging
from unittest.mock import AsyncMock, MagicMock

import pytest

from custom_components.dell_idrac_fan_control import redfish as rf
from custom_components.dell_idrac_fan_control.coordinator import FanControlCoordinator
from custom_components.dell_idrac_fan_control.ipmi import IpmiClient, IpmiError
from custom_components.dell_idrac_fan_control.redfish import RedfishClient, RedfishError

DATA = {
    "/redfish/v1": {"Systems": {"@odata.id": "/S"}, "Managers": {"@odata.id": "/M"}},
    "/S": {"Members": [{"@odata.id": "/S/System.Embedded.1"}]},
    "/S/System.Embedded.1": {
        "Model": "R720xd",
        "Links": {"Chassis": [{"@odata.id": "/C"}], "ManagedBy": [{"@odata.id": "/M/i"}]},
    },
    "/M/i": {"Id": "iDRAC"},
    "/C": {"Thermal": {"@odata.id": "/C/T"}, "Power": {"@odata.id": "/C/P"}},
    "/C/T": {"Fans": [], "Temperatures": []},
    "/C/P": {"PowerControl": [], "PowerSupplies": []},
}


def make_client(delay=0.0, fail=None):
    client = RedfishClient("10.0.0.9")
    state = {"calls": [], "active": 0, "peak": 0}

    class Resp:
        status = 200

        def __init__(self, path):
            self.path = path

        async def __aenter__(self):
            state["active"] += 1
            state["peak"] = max(state["peak"], state["active"])
            try:
                await asyncio.sleep(delay)
                if fail == self.path:
                    raise rf.aiohttp.ClientError("boom")
            except BaseException:
                state["active"] -= 1  # __aexit__ is not called if enter fails
                raise
            return self

        async def __aexit__(self, *a):
            state["active"] -= 1
            return False

        async def json(self, content_type=None):
            return DATA[self.path]

    class Sess:
        def get(self, path, headers=None):
            state["calls"].append(path)
            return Resp(path)

    async def fake():
        return Sess()

    client._ensure_session = fake
    return client, state


async def test_first_refresh_reuses_discovery_system_once():
    client, st = make_client()
    first = await client.get_all_data()
    assert st["calls"].count("/S/System.Embedded.1") == 1
    assert first["system"]["model"] == "R720xd"
    # Later polls must fetch fresh System data again.
    await client.get_all_data()
    assert st["calls"].count("/S/System.Embedded.1") == 2
    assert st["calls"].count("/C") == 2


async def test_concurrency_bounded_and_faster():
    client, st = make_client(delay=0.05)
    await client.get_all_data()  # discovery
    st["peak"] = 0
    loop = asyncio.get_running_loop()
    t = loop.time()
    await client.get_all_data()
    elapsed = loop.time() - t
    assert 1 < st["peak"] <= rf.MAX_CONCURRENT_REQUESTS
    # 5 sequential requests would take >= 0.25s
    assert elapsed < 0.23


async def test_dependent_requests_run_after_chassis():
    client, st = make_client()
    await client.get_all_data()
    calls = st["calls"]
    assert calls.index("/C") < calls.index("/C/T")
    assert calls.index("/C") < calls.index("/C/P")


async def test_failure_propagates_and_cancels_siblings():
    client, st = make_client(delay=0.05, fail="/M/i")
    with pytest.raises(RedfishError, match="Manager"):
        await client.get_all_data()
    await asyncio.sleep(0.1)
    assert st["active"] == 0  # no request left running


async def test_cancellation_propagates():
    client, st = make_client(delay=5)
    task = asyncio.create_task(client.get_all_data())
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert st["active"] == 0


# --- IPMI degraded mode (clients mocked: no packets, no fan commands) -------


async def test_ipmi_error_lists_each_profile(monkeypatch):
    client = IpmiClient("10.0.0.5", password="s3cret")

    class FakeSession:
        def __init__(self, *a):
            pass

        async def connect(self):
            raise IpmiError("RAKP2 status 0x0a")

        async def close_safe(self):
            pass

    monkeypatch.setattr(
        "custom_components.dell_idrac_fan_control.ipmi._Session", FakeSession
    )
    with pytest.raises(IpmiError) as err:
        await client.get_device_id()
    msg = str(err.value)
    assert "sha256-aes128: RAKP2 status 0x0a" in msg
    assert "sha1-aes128: RAKP2 status 0x0a" in msg
    assert "s3cret" not in msg


async def test_fan_coordinator_warns_once_then_recovers(caplog):
    caplog.set_level(logging.DEBUG)
    ipmi = MagicMock()
    ipmi.host = "10.0.0.5"
    ipmi.get_device_id = AsyncMock(
        side_effect=[IpmiError("x: RAKP2 status 0x0a")] * 2 + [{"device_id": 1}]
    )
    coord = FanControlCoordinator.__new__(FanControlCoordinator)
    coord.client, coord._mode, coord._speed = ipmi, "unknown", None
    coord._probe_failing = False

    d1 = await coord._async_update_data()
    d2 = await coord._async_update_data()
    assert d1["connection_ok"] is False and "0x0a" in d1["error"]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "10.0.0.5" in warnings[0].getMessage()
    d3 = await coord._async_update_data()
    assert d3["connection_ok"] is True
    assert any("recovered" in r.getMessage() for r in caplog.records)
    ipmi.set_manual_fan_speed.assert_not_called()
    ipmi.set_automatic_fan_mode.assert_not_called()
