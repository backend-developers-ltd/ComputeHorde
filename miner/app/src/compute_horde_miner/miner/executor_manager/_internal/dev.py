import logging
import os
import pathlib
import subprocess

from compute_horde_core.executor_class import ExecutorClass
from django.conf import settings

from compute_horde_miner.miner.executor_manager._internal.base import (
    BaseExecutorManager,
)
from compute_horde_miner.miner.executor_manager.executor_port_dispenser import (
    executor_port_dispenser,
)
from compute_horde_miner.miner.input_cache_auth import issue_cache_token, issue_output_cache_token

logger = logging.getLogger(__name__)

this_dir = pathlib.Path(__file__).parent
executor_dir = this_dir / ".." / ".." / ".." / ".." / ".." / ".." / ".." / "executor"


class DevExecutorManager(BaseExecutorManager):
    async def start_new_executor(self, token, executor_class, timeout):
        logger.debug(f"Starting new executor process: {token=}")
        nginx_port = executor_port_dispenser.get_port()

        env = {
            "MINER_ADDRESS": f"ws://{settings.ADDRESS_FOR_EXECUTORS}:{settings.PORT_FOR_EXECUTORS}",
            "EXECUTOR_TOKEN": token,
            "MINER_CACHE_TOKEN": issue_cache_token(),
            "EXECUTOR_CACHE_MAX_BYTES": str(settings.EXECUTOR_CACHE_MAX_BYTES),
            "PATH": os.environ["PATH"],
            "NGINX_PORT": str(nginx_port),
            "EXECUTOR_ON_HOST": "1",
            # Enable hf_transfer download acceleration package
            # https://huggingface.co/docs/huggingface_hub/package_reference/environment_variables#hfhubenablehftransfer
            "HF_HUB_ENABLE_HF_TRANSFER": "1",
        }
        if output_token := await issue_output_cache_token(token):
            env["MINER_OUTPUT_CACHE_TOKEN"] = output_token
        if docker_host := os.environ.get("DOCKER_HOST"):
            env["DOCKER_HOST"] = docker_host

        return subprocess.Popen(
            [
                "uv",
                "run",
                "python",
                "app/src/manage.py",
                "run_executor",
                *(await self.get_executor_cmdline_args()),
            ],
            env=env,
            cwd=executor_dir,
        )

    async def kill_executor(self, executor):
        logger.info("Killing executor process, PID=%s", getattr(executor, "pid", None))
        try:
            executor.kill()
        except OSError as e:
            logger.error("Failed to kill executor: %s", e)

    async def wait_for_executor(self, executor, timeout):
        try:
            return executor.wait(timeout)
        except subprocess.TimeoutExpired:
            pass

    async def get_manifest(self):
        executor_class = ExecutorClass(settings.DEFAULT_EXECUTOR_CLASS)
        return {executor_class: 1}

    async def get_executor_public_address(self, executor: str) -> str | None:
        return "127.0.0.1"
