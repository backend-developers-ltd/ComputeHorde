import asyncio
import os
import shutil
import tempfile
import zipfile
from pathlib import Path
from typing import IO, BinaryIO

import httpx
from asgiref.sync import sync_to_async
from compute_horde.job_output import output_selection
from compute_horde_core.output_upload import OutputUpload
from compute_horde_core.untrusted_files import open_directory, open_regular_file, walk_regular_files
from compute_horde_core.volume import SingleFileVolume, VolumeDownloadFailed


def cache_endpoint(miner_address: str, path: str) -> httpx.URL:
    address = httpx.URL(miner_address)
    return address.copy_with(
        scheme={"ws": "http", "wss": "https"}.get(address.scheme, address.scheme), path=path
    )


def pack_outputs(directory: Path, upload: OutputUpload, target: IO[bytes]) -> None:
    selection = output_selection(upload)
    with open_directory(directory) as root, zipfile.ZipFile(target, "w") as archive:
        # A remaining-files archive plus the individual uploads covers the whole tree.
        paths = walk_regular_files(root) if selection.archive else sorted(set(selection.paths))
        for path in paths:
            with (
                open_regular_file(root, path) as file,
                os.fdopen(file.fd, "rb", closefd=False) as source,
                archive.open(path, "w", force_zip64=True) as dest,
            ):
                shutil.copyfileobj(source, dest)
    target.seek(0)


async def cache_outputs(
    miner_address: str, token: str, directory: Path, upload: OutputUpload
) -> None:
    endpoint = cache_endpoint(miner_address, "/v1/output-cache/files")
    with tempfile.TemporaryFile() as outputs:
        await sync_to_async(pack_outputs, thread_sensitive=False)(directory, upload, outputs)
        async with httpx.AsyncClient(timeout=60) as client:
            response = await client.post(
                endpoint,
                headers={"Authorization": f"Bearer {token}"},
                files={"outputs": ("outputs.zip", outputs, "application/zip")},
            )
            response.raise_for_status()


class MinerCache:
    def __init__(self, miner_address: str, token: str):
        self.endpoint = cache_endpoint(miner_address, "/v1/input-cache/files")
        self.token = token

    @staticmethod
    def available(response: httpx.Response) -> bool:
        if response.status_code in (401, 403):
            raise VolumeDownloadFailed("Miner input cache authentication rejected")
        return response.status_code not in (404, 405, 501, 502, 503, 504)

    async def download(self, volume: SingleFileVolume, file: BinaryIO, limit: int) -> bool:
        headers = {"Authorization": f"Bearer {self.token}"}
        params = {
            "url": volume.url,
            "cache_key": volume.cache_key,
            "cache_ttl_seconds": volume.cache_ttl_seconds,
        }
        try:
            async with httpx.AsyncClient(headers=headers, follow_redirects=False) as client:
                async with client.stream("POST", self.endpoint, json=params) as response:
                    if not self.available(response):
                        return False
                    if response.status_code not in (202, 303):
                        response.raise_for_status()
                        return False
                    if not (target := response.headers.get("Location")):
                        raise VolumeDownloadFailed("Missing miner input cache location")
                    location = self.endpoint.join(target)
                    if (location.scheme, location.netloc) != (
                        self.endpoint.scheme,
                        self.endpoint.netloc,
                    ):
                        raise VolumeDownloadFailed("Invalid miner input cache location")

                while True:
                    if response.status_code == 202:
                        await asyncio.sleep(int(response.headers.get("Retry-After", "1")))
                    async with client.stream("GET", location) as response:
                        if not self.available(response):
                            return False
                        if response.status_code == 202:
                            continue
                        response.raise_for_status()
                        if response.status_code != 200:
                            raise VolumeDownloadFailed("Unexpected miner input cache response")
                        size = 0
                        if 0 < limit < int(response.headers.get("Content-Length", "0")):
                            raise VolumeDownloadFailed("Input volume too large")
                        async for chunk in response.aiter_bytes():
                            size += len(chunk)
                            if 0 < limit < size:
                                raise VolumeDownloadFailed("Input volume too large")
                            file.write(chunk)
                        return True
        except httpx.TransportError:
            file.seek(0)
            file.truncate()
            return False
