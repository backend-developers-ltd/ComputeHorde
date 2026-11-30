import uuid

from asgiref.sync import async_to_sync
from compute_horde.protocol_messages import V0InitialJobRequest, V0JobRequest


def prepare(runner, volumes, validator="validator-A"):
    job_id = str(uuid.uuid4())
    executor_class = "spin_up-4min.gpu-24gb"
    runner.initial_job_request = V0InitialJobRequest.model_validate(
        {
            "job_uuid": job_id,
            "executor_class": executor_class,
            "timeout_seconds": 30,
            "job_started_receipt_payload": {
                "job_uuid": job_id,
                "miner_hotkey": "miner",
                "validator_hotkey": validator,
                "timestamp": "2025-01-01T00:00:00Z",
                "executor_class": executor_class,
                "is_organic": True,
                "ttl": 5,
            },
            "job_started_receipt_signature": "fixture",
        }
    )
    runner.full_job_request = V0JobRequest.model_validate(
        {
            "job_uuid": job_id,
            "executor_class": executor_class,
            "docker_image": "busybox:1.37",
            "docker_run_options_preset": "none",
            "docker_run_cmd": [],
            "volume": {"volume_type": "multi_volume", "volumes": volumes},
        }
    )
    async_to_sync(runner.download_volume)()
