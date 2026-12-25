"""Integration tests against a real dfdaemon.

These tests only run on a machine where dfdaemon is running and its download
socket exists (Linux). Override the socket path with DFGET_ENDPOINT if needed.
In networks where huggingface.co is not reachable, set DFGET_HF_BASE_URL to a
mirror (for example https://hf-mirror.com); DFGET_MS_BASE_URL does the same for
ModelScope.

Run with:
    pytest tests/test_integration.py -v
"""

import os

import pytest

from dfget import DfgetClient

pytestmark = pytest.mark.skipif(
    not os.path.exists("/var/run/dragonfly/dfdaemon.sock")
    and "DFGET_ENDPOINT" not in os.environ,
    reason="dfdaemon socket not found; set DFGET_ENDPOINT or start dfdaemon",
)

HF_BASE_URL = os.environ.get("DFGET_HF_BASE_URL")
MS_BASE_URL = os.environ.get("DFGET_MS_BASE_URL")
REPO_ID = "Qwen/Qwen2.5-0.5B-Instruct"
SMALL_FILES = ["config.json", "generation_config.json", "tokenizer_config.json"]


@pytest.fixture
def client():
    with DfgetClient() as c:
        yield c


def test_http_download(client, tmp_path):
    output = tmp_path / "index.html"
    result = client.download(
        "https://example.com/", str(output), timeout=120, overwrite=True
    )
    assert output.exists()
    assert output.stat().st_size > 0
    assert result.task_id


def test_huggingface_single_file(client, tmp_path):
    output = tmp_path / "config.json"
    result = client.download_huggingface(
        REPO_ID,
        filename="config.json",
        output=str(output),
        base_url=HF_BASE_URL,
        timeout=300,
        overwrite=True,
    )
    assert output.exists()
    assert result.content_length > 0


def test_modelscope_single_file(client, tmp_path):
    output = tmp_path / "config.json"
    result = client.download_modelscope(
        REPO_ID,
        filename="config.json",
        output=str(output),
        base_url=MS_BASE_URL,
        timeout=300,
        overwrite=True,
    )
    assert output.exists()
    assert result.content_length > 0


def test_huggingface_repository(client, tmp_path):
    output = tmp_path / "hf-repo"
    result = client.download_huggingface(
        REPO_ID,
        str(output),
        recursive=True,
        base_url=HF_BASE_URL,
        include_files=SMALL_FILES,
        max_files=10,
        overwrite=True,
        timeout=300,
    )
    assert len(result.files) == len(SMALL_FILES)
    for name in SMALL_FILES:
        assert (output / name).stat().st_size > 0


def test_modelscope_repository(client, tmp_path):
    output = tmp_path / "ms-repo"
    result = client.download_modelscope(
        REPO_ID,
        str(output),
        recursive=True,
        base_url=MS_BASE_URL,
        include_files=SMALL_FILES,
        max_files=10,
        overwrite=True,
        timeout=300,
    )
    assert len(result.files) == len(SMALL_FILES)
    for name in SMALL_FILES:
        assert (output / name).stat().st_size > 0
