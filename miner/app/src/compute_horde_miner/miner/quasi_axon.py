import logging

import bittensor
from bittensor.utils.networking import ip_to_int
from django.conf import settings

logger = logging.getLogger(__name__)


def announce_address_and_port() -> None:
    address = None if settings.BITTENSOR_MINER_ADDRESS_IS_AUTO else settings.BITTENSOR_MINER_ADDRESS
    axon = bittensor.axon(
        wallet=settings.BITTENSOR_WALLET(),
        external_port=settings.BITTENSOR_MINER_PORT,
        external_ip=address,
        port=settings.BITTENSOR_MINER_PORT,
        ip=address,
    )
    info = axon.info()
    endpoint = {
        "version": info.version,
        "ip": ip_to_int(info.ip),
        "port": info.port,
        "ip_type": info.ip_type,
        "protocol": info.protocol,
        "placeholder1": info.placeholder1,
        "placeholder2": info.placeholder2,
    }
    netuid = settings.BITTENSOR_NETUID
    with bittensor.subtensor(network=settings.BITTENSOR_NETWORK) as subtensor:
        current = subtensor.query_subtensor("Axons", params=[netuid, info.hotkey])
        if current and all(current[key] == value for key, value in endpoint.items()):
            logger.debug("Axon already announced on subnet %s", netuid)
            return

        call = subtensor.substrate.compose_call(
            call_module="SubtensorModule",
            call_function="serve_axon",
            call_params={"netuid": netuid, **endpoint},
        )
        subtensor.sign_and_send_extrinsic(
            call=call,
            wallet=axon.wallet,
            sign_with="hotkey",
            wait_for_finalization=True,
            raise_error=True,
        )
    logger.info("Announced %s on port %s for subnet %s", info.ip, info.port, netuid)
