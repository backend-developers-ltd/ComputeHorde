from ipaddress import ip_address

import pytest
from bittensor.core.settings import version_as_int

from compute_horde_miner.miner import quasi_axon


@pytest.mark.parametrize(
    ("address", "stored_port"),
    [
        ("192.0.2.1", None),
        ("auto", 8001),
        ("192.0.2.1", 8000),
    ],
    ids=["empty-entry", "changed-endpoint-auto-ipv6", "already-announced"],
)
def test_announce_address_and_port(settings, mocker, address, stored_port):
    settings.BITTENSOR_NETUID = 12
    settings.BITTENSOR_MINER_PORT = 8000
    settings.BITTENSOR_MINER_ADDRESS = address
    settings.BITTENSOR_MINER_ADDRESS_IS_AUTO = address == "auto"
    wallet = mocker.Mock()
    wallet.hotkey.ss58_address = "miner-hotkey"
    wallet.coldkeypub.ss58_address = "miner-coldkey"
    settings.BITTENSOR_WALLET = lambda: wallet
    discover_ip = mocker.patch(
        "bittensor.utils.networking.get_external_ip", return_value="2001:db8::1"
    )
    connection = mocker.patch.object(quasi_axon.bittensor, "subtensor")
    subtensor = connection.return_value.__enter__.return_value

    ip = ip_address("2001:db8::1" if address == "auto" else address)
    endpoint = {
        "version": version_as_int,
        "ip": int(ip),
        "port": 8000,
        "ip_type": ip.version,
        "protocol": 4,
        "placeholder1": 0,
        "placeholder2": 0,
    }
    subtensor.query_subtensor.return_value = (
        None if stored_port is None else {**endpoint, "port": stored_port, "block": 123}
    )

    quasi_axon.announce_address_and_port()

    assert discover_ip.call_count == int(address == "auto")
    connection.assert_called_once_with(network=settings.BITTENSOR_NETWORK)
    subtensor.query_subtensor.assert_called_once_with("Axons", params=[12, "miner-hotkey"])
    if stored_port == endpoint["port"]:
        subtensor.substrate.compose_call.assert_not_called()
        subtensor.sign_and_send_extrinsic.assert_not_called()
    else:
        subtensor.substrate.compose_call.assert_called_once_with(
            call_module="SubtensorModule",
            call_function="serve_axon",
            call_params={"netuid": 12, **endpoint},
        )
        subtensor.sign_and_send_extrinsic.assert_called_once_with(
            call=subtensor.substrate.compose_call.return_value,
            wallet=wallet,
            sign_with="hotkey",
            wait_for_finalization=True,
            raise_error=True,
        )
