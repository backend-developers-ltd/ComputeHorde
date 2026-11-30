import datetime

from asgiref.sync import async_to_sync
from celery.utils.log import get_task_logger
from compute_horde.dynamic_config import fetch_dynamic_configs_from_contract, sync_dynamic_config
from compute_horde.executor_class import MAX_EXECUTOR_TIMEOUT
from compute_horde.receipts.store.local import LocalFilesystemPagedReceiptStore
from compute_horde.smart_contracts.map_contract import get_dynamic_config_types_from_settings
from constance import config
from django.conf import settings

from compute_horde_miner.celery import app
from compute_horde_miner.miner import eviction, input_cache, quasi_axon
from compute_horde_miner.miner.manifest_commitment import commit_manifest
from compute_horde_miner.miner.models import Validator
from compute_horde_miner.miner.pylon import pylon_client
from compute_horde_miner.miner.receipts import current_store

logger = get_task_logger(__name__)

RECEIPTS_MAX_SERVED_PERIOD = datetime.timedelta(days=1)


@app.task
def announce_address_and_port():
    if not config.SERVING:
        logger.warning("Not announcing address and port, SERVING is disabled in constance config")
        return

    quasi_axon.announce_address_and_port()


@app.task
def fetch_validators():
    debug_validator_keys = set(
        Validator.objects.filter(debug=True, active=True).values_list("public_key", flat=True)
    )

    with pylon_client() as client:
        response = client.identity.get_latest_validators()
    validator_keys = {v.hotkey for v in response.validators} | debug_validator_keys

    to_activate = []
    to_deactivate = []
    to_create = []
    for validator in Validator.objects.all():
        if validator.public_key in validator_keys:
            to_activate.append(validator)
            validator.active = True
            validator_keys.remove(validator.public_key)
        else:
            validator.active = False
            to_deactivate.append(validator)
    for key in validator_keys:
        to_create.append(Validator(public_key=key, active=True))

    Validator.objects.bulk_create(to_create)
    Validator.objects.bulk_update(to_activate + to_deactivate, ["active"])
    logger.info(
        f"Fetched validators. Activated: {len(to_activate)}, deactivated: {len(to_deactivate)}, "
        f"created: {len(to_create)}"
    )


@app.task
def evict_old_data():
    async_to_sync(eviction.evict_all)()


@app.task
def fetch_dynamic_config() -> None:
    if settings.USE_CONTRACT_CONFIG:
        dynamic_configs = get_dynamic_config_types_from_settings()
        fetch_dynamic_configs_from_contract(
            dynamic_configs,
            settings.CONFIG_CONTRACT_ADDRESS,
            namespace=config,
        )
        return

    # if same key exists in both places, common config wins
    sync_dynamic_config(
        config_url=f"https://raw.githubusercontent.com/backend-developers-ltd/compute-horde-dynamic-config/master/miner-config-{settings.DYNAMIC_CONFIG_ENV}.json",
        namespace=config,
    )
    sync_dynamic_config(
        config_url=f"https://raw.githubusercontent.com/backend-developers-ltd/compute-horde-dynamic-config/master/common-config-{settings.DYNAMIC_CONFIG_ENV}.json",
        namespace=config,
    )


@app.task
def archive_receipt_pages():
    store = async_to_sync(current_store)()
    if not isinstance(store, LocalFilesystemPagedReceiptStore):
        logger.info(f"Skipping archival: incompatible store: {type(store)}")
        return

    store.archive_old_pages()


@app.task
def commit_manifest_to_chain():
    """
    Commits manifest to chain.
    """
    try:
        from compute_horde_miner.miner.executor_manager import current

        manifest = async_to_sync(current.executor_manager.get_manifest)()

        with pylon_client() as client:
            success = commit_manifest(manifest, client)
        if success:
            logger.info("Successfully committed manifest to chain")
        else:
            logger.warning("Failed to commit manifest to chain")

    except Exception as e:
        logger.error(f"Error in commit_manifest_to_chain: {e}", exc_info=True)


@app.task
def prepare_executor_image():
    from compute_horde_miner.miner.executor_manager import current

    async_to_sync(current.executor_manager.prepare_executor_image)()


@app.task(time_limit=int(MAX_EXECUTOR_TIMEOUT))
def fill_input_cache(entry_id: str, url: str, ttl: int) -> None:
    input_cache.fill(entry_id, url, ttl)


@app.task
def sweep_input_cache() -> None:
    input_cache.sweep()
