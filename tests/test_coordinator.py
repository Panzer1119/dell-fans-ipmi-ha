from custom_components.dell_idrac_fan_control.ipmi import IpmiClient
from custom_components.dell_idrac_fan_control.redfish import RedfishClient


def test_clients_expose_host_for_coordinator_names():
    # Coordinators build their names from client.host.
    assert RedfishClient("10.0.0.1").host == "10.0.0.1"
    assert IpmiClient("10.0.0.2").host == "10.0.0.2"
