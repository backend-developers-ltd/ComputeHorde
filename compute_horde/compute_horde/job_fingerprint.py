import base64
import hashlib
import io
import zipfile
import zlib

from compute_horde_core.volume import (
    HuggingfaceVolume,
    InlineVolume,
    MultiVolume,
    SingleFileVolume,
    Volume,
    ZipUrlVolume,
)

from compute_horde.job_output import output_selection
from compute_horde.protocol_messages import V0InitialJobRequest, V0JobRequest
from compute_horde.utils import canonical_json


def _inline_files(contents: str) -> list[tuple[str, str]]:
    files = []
    with zipfile.ZipFile(io.BytesIO(base64.b64decode(contents))) as archive:
        for info in sorted(archive.infolist(), key=lambda item: item.filename):
            with archive.open(info) as file:
                digest = hashlib.sha256()
                while chunk := file.read(256 * 1024):
                    digest.update(chunk)
                files.append((info.filename, digest.hexdigest()))
    return files


def _inputs(volume: Volume | None) -> list[dict[str, object]]:
    if volume is None:
        return []
    items = volume.volumes if isinstance(volume, MultiVolume) else [volume]
    inputs = []
    for item in items:
        identity: dict[str, object] = {
            "type": item.volume_type,
            "path": item.relative_path or "",
        }
        if isinstance(item, SingleFileVolume):
            if item.cache_key is not None:
                identity["cache_key"] = item.cache_key
            else:
                identity["url"] = item.url
        elif isinstance(item, ZipUrlVolume):
            identity["url"] = item.contents
        elif isinstance(item, InlineVolume):
            identity["files"] = _inline_files(item.contents)
        elif isinstance(item, HuggingfaceVolume):
            patterns = item.allow_patterns
            identity.update(
                repo_id=item.repo_id,
                repo_type=item.repo_type,
                revision=item.revision,
                allow_patterns=sorted(patterns) if isinstance(patterns, list) else patterns,
            )
        inputs.append(identity)
    return sorted(inputs, key=lambda item: (str(item["path"]), canonical_json(item)))


def job_fingerprint(initial: V0InitialJobRequest, job: V0JobRequest) -> str | None:
    if (
        initial.streaming_details is not None
        or initial.executor_class != job.executor_class
        or (initial.docker_image is not None and initial.docker_image != job.docker_image)
        or (initial.volume is not None and job.volume is not None)
    ):
        return None
    try:
        inputs = _inputs(initial.volume or job.volume)
    except (ValueError, OSError, RuntimeError, EOFError, zipfile.BadZipFile, zlib.error):
        # Leave malformed inline inputs to the normal download failure path.
        return None

    spec = {
        "executor_class": job.executor_class,
        "image": job.docker_image,
        "preset": job.docker_run_options_preset,
        "args": job.docker_run_cmd,
        "script": job.raw_script,
        "env": job.env,
        "artifacts_dir": job.artifacts_dir,
        "inputs": inputs,
        "outputs": output_selection(job.output_upload),
    }
    return "v1:" + hashlib.sha256(canonical_json(spec).encode()).hexdigest()
