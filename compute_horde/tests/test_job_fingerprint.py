import base64
import io
import zipfile

import pytest
from compute_horde_core.executor_class import ExecutorClass
from compute_horde_core.output_upload import (
    MultiUpload,
    SingleFilePostUpload,
    SingleFilePutUpload,
    ZipAndHttpPostUpload,
    ZipAndHttpPutUpload,
)
from compute_horde_core.streaming import StreamingDetails
from compute_horde_core.volume import (
    HuggingfaceVolume,
    InlineVolume,
    MultiVolume,
    SingleFileVolume,
    ZipUrlVolume,
)

from compute_horde.executor_class import DEFAULT_EXECUTOR_CLASS
from compute_horde.job_fingerprint import job_fingerprint
from compute_horde.protocol_messages import V0InitialJobRequest, V0JobRequest


def fingerprint(volume=None, output=None, **changes):
    job = V0JobRequest.model_validate(
        {
            "job_uuid": "job",
            "executor_class": DEFAULT_EXECUTOR_CLASS,
            "docker_image": "image",
            "docker_run_options_preset": "none",
            "docker_run_cmd": ["one", "two"],
            "env": {"A": "a", "B": "b"},
            "output_upload": output,
            **changes,
        }
    )
    initial = V0InitialJobRequest.model_construct(
        job_uuid=job.job_uuid, executor_class=job.executor_class, volume=volume
    )
    return job_fingerprint(initial, job)


@pytest.mark.parametrize(
    "changes",
    [
        {"executor_class": next(c for c in ExecutorClass if c != DEFAULT_EXECUTOR_CLASS)},
        {"docker_image": "another"},
        {"docker_run_options_preset": "nvidia_all"},
        {"docker_run_cmd": ["two", "one"]},
        {"raw_script": "print(1)"},
        {"env": {"A": "changed", "B": "b"}},
        {"artifacts_dir": "/artifacts"},
    ],
)
def test_execution_spec(changes):
    original = fingerprint()
    assert original.startswith("v1:")
    assert original == fingerprint(job_uuid="another", env={"B": "b", "A": "a"})
    assert original != fingerprint(**changes)


def test_combining_requests():
    job = V0JobRequest(
        job_uuid="job",
        executor_class=DEFAULT_EXECUTOR_CLASS,
        docker_image="image",
        docker_run_options_preset="none",
        docker_run_cmd=[],
    )
    volume = ZipUrlVolume(contents="https://host/file?sig=1")
    initial = V0InitialJobRequest.model_construct(
        job_uuid="job", executor_class=job.executor_class, volume=volume, timeout_seconds=123
    )
    original = job_fingerprint(initial, job)
    initial.volume = None
    initial.timeout_seconds = 456
    job.volume = volume
    assert original == job_fingerprint(initial, job)
    initial.streaming_details = StreamingDetails(public_key="key")
    assert job_fingerprint(initial, job) is None


def test_http_identity_and_input_order():
    file = SingleFileVolume(relative_path="a", url="https://host/file?sig=1")
    archive = ZipUrlVolume(contents=file.url, relative_path="b")
    volume = MultiVolume(volumes=[archive, file])
    original = fingerprint(volume)
    assert original == fingerprint(MultiVolume(volumes=[file, archive]))
    assert volume.volumes == [archive, file]
    assert original != fingerprint(MultiVolume(volumes=[file]))
    assert fingerprint(file) != fingerprint(ZipUrlVolume(contents=file.url, relative_path="a"))
    assert fingerprint(file) != fingerprint(file.model_copy(update={"relative_path": "c"}))
    assert fingerprint(file) != fingerprint(
        file.model_copy(update={"url": "https://host/file?sig=2"})
    )
    keyed = SingleFileVolume(**file.model_dump(), cache_key="key", cache_ttl_seconds=1)
    assert fingerprint(keyed) == fingerprint(
        keyed.model_copy(update={"url": "changed", "cache_ttl_seconds": 9})
    )
    assert fingerprint(keyed) != fingerprint(keyed.model_copy(update={"cache_key": "other"}))
    assert fingerprint(keyed) != fingerprint(SingleFileVolume(relative_path="a", url="key"))


def test_inline_zip_identity():
    def inline(year, name="file", content=b"bytes"):
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w") as archive:
            archive.writestr(zipfile.ZipInfo(name, (year, 1, 1, 0, 0, 0)), content)
        return InlineVolume(contents=base64.b64encode(out.getvalue()).decode())

    original = fingerprint(inline(2000))
    assert original == fingerprint(inline(2010))
    assert original != fingerprint(inline(2000, name="renamed"))
    assert original != fingerprint(inline(2000, content=b"changed"))
    assert fingerprint(InlineVolume(contents="invalid")) is None


def test_huggingface_selection():
    volume = HuggingfaceVolume(repo_id="org/repo", revision="123", allow_patterns=["a", "b"])
    original = fingerprint(volume)
    assert original == fingerprint(
        volume.model_copy(update={"token": "new", "allow_patterns": ["b", "a"]})
    )
    for changes in [
        {"repo_id": "other"},
        {"revision": "new"},
        {"repo_type": "dataset"},
        {"allow_patterns": "a"},
    ]:
        assert original != fingerprint(volume.model_copy(update=changes))


def test_output_selection():
    a = SingleFilePutUpload(relative_path="a", url="old")
    b = SingleFilePostUpload(relative_path="dir/b", url="old")
    new_a = SingleFilePostUpload(
        relative_path="a", url="new", signed_headers={"x": "new"}, form_fields={"field": "new"}
    )
    archive = ZipAndHttpPutUpload(url="old")
    both = MultiUpload(uploads=[a, b])
    assert fingerprint(output=a) == fingerprint(output=new_a)
    assert fingerprint(output=both) == fingerprint(output=MultiUpload(uploads=[b, new_a]))
    assert fingerprint(output=archive) == fingerprint(output=ZipAndHttpPostUpload(url="new"))
    choices = [
        None,
        a,
        b,
        archive,
        both,
        MultiUpload(uploads=[], system_output=archive),
        MultiUpload(uploads=[a, b], system_output=archive),
    ]
    assert len({fingerprint(output=choice) for choice in choices}) == len(choices)
