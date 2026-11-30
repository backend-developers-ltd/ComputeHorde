import asyncio
from typing import BinaryIO

import httpx
from compute_horde_core.volume import SingleFileVolume, VolumeDownloadFailed


class MinerCache:
    def __init__(self, miner_address: str, token: str):
        address = httpx.URL(miner_address)
        self.endpoint = address.copy_with(
            scheme={"ws": "http", "wss": "https"}.get(address.scheme, address.scheme),
            path="/v1/input-cache/files",
        )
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
