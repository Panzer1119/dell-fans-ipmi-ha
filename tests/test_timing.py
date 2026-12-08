"""Tests for timing diagnostics and the Redfish request flow (all mocked)."""
import asyncio
import logging

import pytest

from custom_components.dell_idrac_fan_control.redfish import RedfishClient
from custom_components.dell_idrac_fan_control.timing import log_duration


def _msgs(caplog):
    return [r.getMessage() for r in caplog.records]


async def test_log_duration_ok_failed_cancelled(caplog):
    caplog.set_level(logging.DEBUG)
    with log_duration("t", "a"):
        pass
    with pytest.raises(ValueError):
        with log_duration("t", "b"):
            raise ValueError("secret-ish text must not be logged")
    with pytest.raises(asyncio.CancelledError):
        with log_duration("t", "c"):
            raise asyncio.CancelledError
    m = _msgs(caplog)
    assert "[t] a: ok in" in m[0]
    assert "[t] b: FAILED (ValueError) in" in m[1]
    assert "secret-ish" not in " ".join(m)
    assert "[t] c: CANCELLED in" in m[2]


async def test_get_all_data_fetches_chassis_once_and_logs(caplog):
    caplog.set_level(logging.DEBUG)
    client = RedfishClient("10.0.0.9", password="hunter2")
    calls = []
    data = {
        "/redfish/v1": {
            "Systems": {"@odata.id": "/S"},
            "Managers": {"@odata.id": "/M"},
        },
        "/S": {"Members": [{"@odata.id": "/S/System.Embedded.1"}]},
        "/S/System.Embedded.1": {
            "Links": {"Chassis": [{"@odata.id": "/C"}],
                      "ManagedBy": [{"@odata.id": "/M/iDRAC"}]}},
        "/M/iDRAC": {},
        "/C": {"Thermal": {"@odata.id": "/C/T"}, "Power": {"@odata.id": "/C/P"}},
        "/C/T": {"Fans": [], "Temperatures": []},
        "/C/P": {"PowerControl": [], "PowerSupplies": []},
    }

    class Resp:
        def __init__(self, path):
            self.path, self.status = path, 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def json(self, content_type=None):
            return data[self.path]

    class Sess:
        def get(self, path, headers=None):
            calls.append(path)
            return Resp(path)

    async def fake():
        return Sess()

    client._ensure_session = fake
    result = await client.get_all_data()
    assert set(result) == {"system", "manager", "thermal", "power"}
    assert calls.count("/C") == 1
    text = " ".join(_msgs(caplog))
    assert "[redfish 10.0.0.9] GET /C (Chassis): ok" in text
    assert "status=200" in text
    assert "get_all_data: ok" in text
    assert "hunter2" not in text and "Authorization" not in text
