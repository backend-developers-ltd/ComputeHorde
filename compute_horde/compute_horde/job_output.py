import json
from pathlib import Path
from typing import Literal, NamedTuple

from compute_horde_core.output_upload import (
    MultiUpload,
    OutputUpload,
    OutputUploader,
    SingleFilePostUpload,
    SingleFilePutUpload,
)


class OutputSelection(NamedTuple):
    paths: list[str]
    archive: Literal["full", "remaining"] | None


def output_selection(upload: OutputUpload | None) -> OutputSelection:
    if upload is None:
        return OutputSelection([], None)
    if isinstance(upload, MultiUpload):
        return OutputSelection(
            sorted(item.relative_path for item in upload.uploads),
            "remaining" if upload.system_output else None,
        )
    if isinstance(upload, SingleFilePostUpload | SingleFilePutUpload):
        return OutputSelection([upload.relative_path], None)
    return OutputSelection([], "full")


async def upload_outputs(
    directory: Path, upload: OutputUpload | None, max_size_bytes: int | None = None
) -> dict[str, str]:
    if upload is None or (
        isinstance(upload, MultiUpload) and not upload.uploads and not upload.system_output
    ):
        return {}
    uploader = OutputUploader.for_upload_output(upload)
    if max_size_bytes is not None:
        uploader.max_size_bytes = max_size_bytes
    results = await uploader.upload(directory)
    return {key: json.dumps(response.model_dump()) for key, response in results.items()}
