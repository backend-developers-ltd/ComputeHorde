import asyncio
import json

# from enum import pickle_by_enum_name
import uuid
from contextlib import asynccontextmanager
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch

import pytest
import websockets
from asgiref.sync import sync_to_async
from channels.layers import get_channel_layer
from compute_horde.executor_class import DEFAULT_EXECUTOR_CLASS
from compute_horde.fv_protocol.facilitator_requests import OrganicJobRequest, Response
from compute_horde.fv_protocol.validator_requests import (
    JobStatusUpdate,
    V0AuthenticationRequest,
    V0MachineSpecsUpdate,
)
from compute_horde.protocol_consts import TRUSTED_MINER_FAKE_KEY
from compute_horde_core.signature import BittensorWalletSigner, SignatureScope
from django.utils import timezone

from compute_horde_validator.validator.allowance.default import allowance
from compute_horde_validator.validator.allowance.tests.mockchain import set_block_number
from compute_horde_validator.validator.allowance.types import MetagraphData
from compute_horde_validator.validator.allowance.utils import blocks, manifests
from compute_horde_validator.validator.allowance.utils.supertensor import supertensor
from compute_horde_validator.validator.models import (
    Miner,
    MinerBlacklist,
    MinerManifest,
    OrganicJob,
    ValidatorWhitelist,
)
from compute_horde_validator.validator.organic_jobs.facilitator_client import (
    FacilitatorClient,
)
from compute_horde_validator.validator.utils import MACHINE_SPEC_CHANNEL

from ..helpers import (
    MockFaillingMinerClient,
    MockSuccessfulMinerClient,
    get_dummy_job_cheated_request_v0,
    get_dummy_job_request_v2,
    get_keypair,
)

DYNAMIC_ORGANIC_JOB_MAX_RETRIES_OVERRIDE = 3

# Ensure collateral threshold defaults to 0 for these tests unless explicitly overridden
pytestmark = pytest.mark.override_config(DYNAMIC_MINIMUM_COLLATERAL_AMOUNT_WEI=0)


@asynccontextmanager
async def async_patch_all():
    with await sync_to_async(set_block_number)(1000):
        await sync_to_async(manifests.sync_manifests)()
    for block_number in range(1001, 1005):
        with await sync_to_async(set_block_number)(block_number):
            await sync_to_async(blocks.process_block_allowance_with_reporting)(
                block_number, supertensor_=supertensor()
            )

    with await sync_to_async(set_block_number)(1006):
        hotkeys = await sync_to_async(list)(Miner.objects.values_list("hotkey", flat=True))
        metagraph = MetagraphData.model_construct(
            block=1006,
            block_hash="hash_1006",
            total_stake=[],
            uids=[],
            hotkeys=hotkeys,
            serving_hotkeys=hotkeys,
        )

        allowance_instance = allowance()

        def fake_get_metagraph(block: int | None = None) -> MetagraphData:
            return metagraph

        with (
            patch(
                "compute_horde_validator.validator.organic_jobs.facilitator_client.verify_request_or_fail",
                return_value=True,
            ),
            patch("turbobt.Bittensor"),
            patch.object(allowance_instance, "get_metagraph", new=fake_get_metagraph),
        ):
            yield


async def setup_db(n: int = 1):
    now = timezone.now()
    miners = [
        await Miner.objects.acreate(hotkey=f"miner_{i}", collateral_wei=Decimal(10**18))
        for i in range(0, n)
    ]
    for i, miner in enumerate(miners):
        await MinerManifest.objects.acreate(
            miner=miner,
            created_at=now - timedelta(minutes=i * 2),
            executor_class=DEFAULT_EXECUTOR_CLASS,
            online_executor_count=5,
        )


async def reap_tasks(*tasks: asyncio.Task):
    for task in tasks:
        task.cancel()

    await asyncio.gather(
        *tasks,
        return_exceptions=True,
    )


class FacilitatorWs:
    def __init__(self):
        self.condition = asyncio.Condition()
        self.facilitator_error = None

    async def wait(self):
        async with self.condition:
            await self.condition.wait()

    def get_dummy_job(self, job_uuid) -> OrganicJobRequest:
        return get_dummy_job_request_v2(job_uuid)

    async def verify_auth(self, ws):
        response = await asyncio.wait_for(ws.recv(), timeout=5)
        V0AuthenticationRequest.model_validate_json(response)
        await asyncio.wait_for(ws.send(Response(status="success").model_dump_json()), timeout=5)

    async def verify_job_status_update(self, ws):
        # received
        response = await asyncio.wait_for(ws.recv(), timeout=1)
        JobStatusUpdate.model_validate_json(response)
        # accept or decline
        response = await asyncio.wait_for(ws.recv(), timeout=1)
        JobStatusUpdate.model_validate_json(response)
        # executor ready
        response = await asyncio.wait_for(ws.recv(), timeout=1)
        JobStatusUpdate.model_validate_json(response)
        # volumes downloaded or failed
        response = await asyncio.wait_for(ws.recv(), timeout=1)
        JobStatusUpdate.model_validate_json(response)
        # execution done or failed
        response = await asyncio.wait_for(ws.recv(), timeout=1)
        JobStatusUpdate.model_validate_json(response)
        # finished or failed
        response = await asyncio.wait_for(ws.recv(), timeout=1)
        JobStatusUpdate.model_validate_json(response)

    async def serve(self, ws):
        try:
            await self.verify_auth(ws)

            # send job request
            job_uuid = str(uuid.uuid4())
            await asyncio.wait_for(
                ws.send(self.get_dummy_job(job_uuid).model_dump_json()), timeout=5
            )

            await self.verify_job_status_update(ws)

            organic_job = await asyncio.wait_for(
                OrganicJob.objects.aget(job_uuid=job_uuid), timeout=5
            )
            if organic_job.status != OrganicJob.Status.COMPLETED:
                self.facilitator_error = Exception(f"job not completed: {organic_job.status}")
        except TimeoutError:
            self.facilitator_error = Exception("timed out")
        except Exception as e:
            self.facilitator_error = e
        finally:
            async with self.condition:
                self.condition.notify()


class FacilitatorJobOnTrustedMiner(FacilitatorWs):
    def get_dummy_job(self, job_uuid):
        return get_dummy_job_request_v2(job_uuid, on_trusted_miner=True)

    async def serve(self, ws):
        try:
            await self.verify_auth(ws)

            # send job request
            job_uuid = str(uuid.uuid4())
            await asyncio.wait_for(
                ws.send(self.get_dummy_job(job_uuid).model_dump_json()), timeout=5
            )

            await self.verify_job_status_update(ws)

            organic_job = await asyncio.wait_for(
                OrganicJob.objects.select_related("miner").aget(job_uuid=job_uuid),
                timeout=5,
            )
            if organic_job.status != OrganicJob.Status.COMPLETED:
                self.facilitator_error = Exception(f"job not completed: {organic_job.status}")
            elif organic_job.miner.hotkey != TRUSTED_MINER_FAKE_KEY:
                self.facilitator_error = Exception("Selected miner is not TRUSTED_MINER")
            elif organic_job.miner_address != "fakehost":
                self.facilitator_error = Exception(
                    "Selected miner address is not of the trusted miner"
                )
            elif organic_job.miner_port != 1234:
                self.facilitator_error = Exception(
                    "Selected miner port is not of the trusted miner"
                )
        except TimeoutError:
            self.facilitator_error = Exception("timed out")
        except Exception as e:
            self.facilitator_error = e
        finally:
            async with self.condition:
                self.condition.notify()


class FacilitatorBadMessageWs(FacilitatorWs):
    async def serve(self, ws):
        job_uuid = str(uuid.uuid4())

        # auth
        await ws.recv()
        await ws.send(Response(status="success").model_dump_json())

        # send bad job request
        await ws.send('{"job_request": "invalid"}')

        num_jobs = await OrganicJob.objects.filter(job_uuid=job_uuid).acount()
        if num_jobs != 0:
            self.facilitator_error = Exception("should not have created job")

        async with self.condition:
            self.condition.notify()


class FacilitatorJobStatusUpdatesWsV2Retries(FacilitatorWs):
    async def serve(self, ws):
        try:
            await self.verify_auth(ws)

            # send job request
            job_uuid = str(uuid.uuid4())
            await asyncio.wait_for(
                ws.send(self.get_dummy_job(job_uuid).model_dump_json()), timeout=5
            )

            for _ in range(DYNAMIC_ORGANIC_JOB_MAX_RETRIES_OVERRIDE):
                await self.verify_job_status_update(ws)

            organic_job = await asyncio.wait_for(
                OrganicJob.objects.aget(job_uuid=job_uuid), timeout=5
            )
            if organic_job.status != OrganicJob.Status.FAILED:
                self.facilitator_error = Exception("job should have failed after retries")
        except TimeoutError:
            self.facilitator_error = Exception("timed out")
        except Exception as e:
            self.facilitator_error = e
        finally:
            async with self.condition:
                self.condition.notify()


@pytest.mark.asyncio
@pytest.mark.django_db(databases=["default", "default_alias"], transaction=True)
@pytest.mark.parametrize(
    "ws_server_cls",
    [
        FacilitatorWs,
        FacilitatorBadMessageWs,
    ],
)
@patch(
    "compute_horde_validator.validator.organic_jobs.miner_driver.MinerClient",
    MockSuccessfulMinerClient,
)
async def test_facilitator_client__job_completed(ws_server_cls):
    await setup_db()
    ws_server = ws_server_cls()
    async with async_patch_all():
        async with websockets.serve(ws_server.serve, "127.0.0.1", 0) as server:
            host, port = server.sockets[0].getsockname()
            facilitator_uri = f"ws://{host}:{port}/"
            facilitator_client = FacilitatorClient(get_keypair(), facilitator_uri)

            async with ws_server.condition:
                task = asyncio.create_task(facilitator_client.run_forever())
                await ws_server.condition.wait()

            await reap_tasks(task)

            if ws_server.facilitator_error:
                pytest.fail(f"Test failed due to: {ws_server.facilitator_error}")


@pytest.mark.asyncio
@pytest.mark.django_db(databases=["default", "default_alias"], transaction=True)
async def test_facilitator_client__external_cheated_job(miner, validator_keypair):
    client = FacilitatorClient(get_keypair(), "ws://127.0.0.1:1233/")
    job = await OrganicJob.objects.acreate(
        miner=miner,
        miner_address="127.0.0.1",
        miner_address_ip_version=4,
        miner_port=8080,
        status=OrganicJob.Status.COMPLETED,
    )
    payload = {"job_uuid": str(job.job_uuid), "details": {"expected": "abc", "actual": "def"}}
    signature = BittensorWalletSigner(validator_keypair).sign(json.dumps(payload, sort_keys=True))
    signature.signature_scope = SignatureScope.FullRequest
    message = {
        "type": "job.cheated",
        "message_type": "V0JobCheated",
        "signature": signature.model_dump(),
        **payload,
    }

    with patch(
        "compute_horde_validator.validator.organic_jobs.facilitator_client.slash_collateral_task.delay"
    ) as slash:
        await client.handle_message(json.dumps(message))
        await ValidatorWhitelist.objects.acreate(hotkey=signature.signatory)
        await client.handle_message(json.dumps({**message, "details": {"tampered": True}}))
        await job.arefresh_from_db()
        assert not job.cheated

        await client.handle_message(json.dumps(message))
        await client.handle_message(json.dumps(message))
        await job.arefresh_from_db()
        assert job.cheated and job.cheat_reported_at is not None
        assert (
            await MinerBlacklist.objects.aget()
        ).reason == MinerBlacklist.BlacklistReason.JOB_CHEATED
        slash.assert_called_once_with(str(job.job_uuid))


@pytest.mark.asyncio
@pytest.mark.django_db(databases=["default", "default_alias"], transaction=True)
async def test_facilitator_client__cheated_job():
    from compute_horde_validator.validator.models import SystemEvent

    await setup_db()
    facilitator_client = FacilitatorClient(get_keypair(), "ws://127.0.0.1:1233/")
    job_uuid = str(uuid.uuid4())
    trusted_job_uuid = str(uuid.uuid4())
    cheat_details = {
        "expected_hash": "expected_hash",
        "actual_hash": "def456",
        "reason": "hash_mismatch",
    }
    cheated_job_request = get_dummy_job_cheated_request_v0(
        job_uuid,
        trusted_job_uuid,
        details=cheat_details,
    )

    async with async_patch_all():
        miner = await Miner.objects.afirst()
        job = await OrganicJob.objects.acreate(
            job_uuid=job_uuid,
            miner=miner,
            block=1000,
            miner_address="127.0.0.1",
            miner_address_ip_version=4,
            miner_port=8080,
            status=OrganicJob.Status.COMPLETED,
        )
        assert job.cheated is False

        await facilitator_client.process_miner_cheat_report(cheated_job_request)
        await job.arefresh_from_db()
        assert job.cheated is True
        assert await MinerBlacklist.objects.acount() == 1
        assert (
            await MinerBlacklist.objects.aget(miner_id=miner.id)
        ).reason == MinerBlacklist.BlacklistReason.JOB_CHEATED

        system_event = (
            await SystemEvent.objects.using("default_alias")
            .filter(
                type=SystemEvent.EventType.MINER_ORGANIC_JOB_FAILURE,
                subtype=SystemEvent.EventSubType.JOB_CHEATED,
            )
            .afirst()
        )
        assert system_event is not None
        assert system_event.data["job_uuid"] == job_uuid
        assert system_event.data["trusted_job_uuid"] == trusted_job_uuid
        assert system_event.data["cheat_details"] == cheat_details

        await facilitator_client.process_miner_cheat_report(cheated_job_request)
        await job.arefresh_from_db()
        assert job.cheated is True
        # do not blacklist second time
        assert await MinerBlacklist.objects.acount() == 1


@pytest.mark.override_config(
    DYNAMIC_ORGANIC_JOB_MAX_RETRIES=DYNAMIC_ORGANIC_JOB_MAX_RETRIES_OVERRIDE
)
@pytest.mark.asyncio
@pytest.mark.django_db(databases=["default", "default_alias"], transaction=True)
@pytest.mark.skip(reason="Validator-side job retry is disabled for now")
@patch(
    "compute_horde_validator.validator.organic_jobs.miner_driver.MinerClient",
    MockFaillingMinerClient,
)
async def test_facilitator_client__failed_job_retries():
    await setup_db()
    ws_server = FacilitatorJobStatusUpdatesWsV2Retries()
    async with async_patch_all():
        async with websockets.serve(ws_server.serve, "127.0.0.1", 0) as server:
            host, port = server.sockets[0].getsockname()
            facilitator_uri = f"ws://{host}:{port}/"

            facilitator_client = FacilitatorClient(get_keypair(), facilitator_uri)

            async with ws_server.condition:
                task = asyncio.create_task(facilitator_client.run_forever())
                await ws_server.condition.wait()

            await reap_tasks(task)
            if ws_server.facilitator_error:
                pytest.fail(f"Test failed due to: {ws_server.facilitator_error}")


@pytest.fixture
def specs_msg():
    return {
        "type": "machine.specs",
        "batch_id": str(uuid.uuid4()),
        "miner_hotkey": "miner_hotkey",
        "specs": {
            "cpu": {"cores": 1, "threads": 2, "freq": 3},
            "gpu": {"name": "gpu_name", "memory": 4, "compute": 5},
        },
    }


class FacilitatorExpectMachineSpecsWs(FacilitatorWs):
    async def serve(self, ws):
        response = await asyncio.wait_for(ws.recv(), timeout=5)
        try:
            V0AuthenticationRequest.model_validate_json(response)
        except Exception as e:
            self.facilitator_error = e

        await asyncio.wait_for(ws.send(Response(status="success").model_dump_json()), timeout=5)

        async for message in ws:
            try:
                V0MachineSpecsUpdate.model_validate_json(message)
            except Exception:
                continue
            else:
                async with self.condition:
                    self.condition.notify()


# TODO: this test is flaky, needs proper investigation
@pytest.mark.skip
@pytest.mark.asyncio
@pytest.mark.django_db(databases=["default", "default_alias"], transaction=True)
@patch(
    "compute_horde_validator.validator.organic_jobs.miner_driver.MinerClient",
    MockSuccessfulMinerClient,
)
async def test_wait_for_specs(specs_msg: dict):
    layer = get_channel_layer()
    await layer.send(MACHINE_SPEC_CHANNEL, specs_msg)
    ws_server = FacilitatorExpectMachineSpecsWs()

    async with async_patch_all():
        async with websockets.serve(ws_server.serve, "127.0.0.1", 0) as server:
            host, port = server.sockets[0].getsockname()
            facilitator_uri = f"ws://{host}:{port}/"
            facilitator_client = FacilitatorClient(get_keypair(), facilitator_uri)

            async with ws_server.condition:
                task = asyncio.create_task(facilitator_client.run_forever())
                await asyncio.wait_for(ws_server.condition.wait(), timeout=5)

            await reap_tasks(task)


@pytest.mark.asyncio
@pytest.mark.django_db(databases=["default", "default_alias"], transaction=True)
@patch(
    "compute_horde_validator.validator.organic_jobs.miner_driver.MinerClient",
    MockSuccessfulMinerClient,
)
async def test_routing_to_trusted_miner():
    await setup_db()
    ws_server = FacilitatorJobOnTrustedMiner()
    async with async_patch_all():
        async with websockets.serve(ws_server.serve, "127.0.0.1", 0) as server:
            host, port = server.sockets[0].getsockname()
            facilitator_uri = f"ws://{host}:{port}/"
            facilitator_client = FacilitatorClient(get_keypair(), facilitator_uri)

            async with ws_server.condition:
                task = asyncio.create_task(facilitator_client.run_forever())
                await ws_server.condition.wait()

            await reap_tasks(task)

            if ws_server.facilitator_error:
                # Failed: Test failed due to: job not completed: PENDING
                pytest.fail(f"Test failed due to: {ws_server.facilitator_error}")
