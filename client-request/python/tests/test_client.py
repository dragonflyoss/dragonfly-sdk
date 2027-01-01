"""Unit tests for dfget.DfgetClient with a mocked gRPC stub."""

import os
from unittest import mock

import grpc
import pytest

from dfget import (
    DfgetClient,
    DownloadError,
    InvalidArgumentError,
    OutputExistsError,
)
from dfget._proto import common_pb2, dfdaemon_pb2


def started_response(content_length=100, piece_lengths=(40, 60), is_finished=False):
    return dfdaemon_pb2.DownloadTaskResponse(
        host_id="host-1",
        task_id="task-1",
        peer_id="peer-1",
        download_task_started_response=dfdaemon_pb2.DownloadTaskStartedResponse(
            content_length=content_length,
            pieces=[
                common_pb2.Piece(number=i, offset=sum(piece_lengths[:i]), length=n)
                for i, n in enumerate(piece_lengths)
            ],
            is_finished=is_finished,
        ),
    )


def piece_finished_response(number, offset, length):
    return dfdaemon_pb2.DownloadTaskResponse(
        host_id="host-1",
        task_id="task-1",
        peer_id="peer-1",
        download_piece_finished_response=dfdaemon_pb2.DownloadPieceFinishedResponse(
            piece=common_pb2.Piece(number=number, offset=offset, length=length)
        ),
    )


class FakeRpcError(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.INTERNAL

    def details(self):
        return "backend error"


@pytest.fixture
def client():
    c = DfgetClient(endpoint="unix:///tmp/test-dfdaemon.sock")
    c._stub = mock.MagicMock()
    yield c
    c.close()


def make_client():
    c = DfgetClient(endpoint="unix:///tmp/test-dfdaemon.sock")
    c._stub = mock.MagicMock()
    return c


class TestChannelOptions:
    def test_unix_endpoint_sets_default_authority(self):
        with mock.patch("dfget.client.grpc.insecure_channel") as create:
            client = DfgetClient(endpoint="unix:///tmp/test-dfdaemon.sock")
            create.assert_called_once_with(
                "unix:///tmp/test-dfdaemon.sock",
                options=[("grpc.default_authority", "localhost")],
            )
            client.close()

    def test_tcp_endpoint_has_no_authority_override(self):
        with mock.patch("dfget.client.grpc.insecure_channel") as create:
            client = DfgetClient(endpoint="localhost:4000")
            create.assert_called_once_with("localhost:4000", options=[])
            client.close()


class TestDownload:
    def test_http_request_fields(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter([started_response()])
        output = str(tmp_path / "file.txt")
        result = client.download(
            "https://example.com/file.txt",
            output,
            headers={"Authorization": "Bearer token"},
            timeout=300,
            tag="tag-1",
            application="app-1",
            digest="sha256:abc",
            filtered_query_params=["Signature"],
            overwrite=True,
        )

        request = client._stub.DownloadTask.call_args.args[0]
        download = request.download
        assert download.url == "https://example.com/file.txt"
        assert download.output_path == os.path.abspath(output)
        assert download.type == common_pb2.STANDARD
        assert download.timeout.seconds == 300
        assert download.priority == 6
        assert download.request_header["Authorization"] == "Bearer token"
        assert download.tag == "tag-1"
        assert download.application == "app-1"
        assert download.digest == "sha256:abc"
        assert list(download.filtered_query_params) == ["Signature"]
        assert download.overwrite is True
        assert download.scheduling_policy == common_pb2.AUTO
        assert result.task_id == "task-1"
        assert result.output == output
        assert result.content_length == 100
        assert result.from_cache is False

    def test_progress_callback(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter(
            [
                started_response(content_length=100, piece_lengths=(40, 60)),
                piece_finished_response(0, 0, 40),
                piece_finished_response(1, 40, 60),
            ]
        )
        events = []
        client.download(
            "https://example.com/file.txt",
            str(tmp_path / "file.txt"),
            on_progress=lambda p: events.append(
                (p.downloaded, p.total, p.finished_pieces, p.total_pieces)
            ),
        )
        assert events[0] == (0, 100, 0, 2)
        assert events[1] == (40, 100, 1, 2)
        assert events[2] == (100, 100, 2, 2)

    def test_from_cache(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter(
            [started_response(content_length=100, is_finished=True)]
        )
        result = client.download(
            "https://example.com/file.txt", str(tmp_path / "file.txt")
        )
        assert result.from_cache is True
        assert result.content_length == 100

    def test_cached_task_does_not_double_count_progress(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter(
            [
                started_response(content_length=100, is_finished=True),
                piece_finished_response(0, 0, 40),
                piece_finished_response(1, 40, 60),
            ]
        )
        events = []
        client.download(
            "https://example.com/file.txt",
            str(tmp_path / "file.txt"),
            on_progress=lambda p: events.append((p.downloaded, p.finished_pieces)),
        )
        assert events == [(100, 2), (100, 2), (100, 2)]

    def test_empty_stream_raises(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter([])
        with pytest.raises(DownloadError) as exc_info:
            client.download(
                "https://example.com/file.txt", str(tmp_path / "file.txt")
            )
        assert "without a download started response" in str(exc_info.value)

    def test_on_progress_exception_does_not_break_download(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter(
            [
                started_response(content_length=100),
                piece_finished_response(0, 0, 40),
                piece_finished_response(1, 40, 60),
            ]
        )
        calls = []

        def broken(p):
            calls.append(p)
            raise ValueError("user callback bug")

        result = client.download(
            "https://example.com/file.txt",
            str(tmp_path / "file.txt"),
            on_progress=broken,
        )
        assert result.content_length == 100
        assert len(calls) == 3

    def test_progress_objects_are_copies(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter(
            [
                started_response(content_length=100),
                piece_finished_response(0, 0, 40),
                piece_finished_response(1, 40, 60),
            ]
        )
        events = []
        client.download(
            "https://example.com/file.txt",
            str(tmp_path / "file.txt"),
            on_progress=events.append,
        )
        assert len({id(e) for e in events}) == len(events)
        assert [e.downloaded for e in events] == [0, 40, 100]

    def test_piece_length_upper_bound(self, client, tmp_path):
        with pytest.raises(InvalidArgumentError):
            client.download(
                "https://example.com/file.txt",
                str(tmp_path / "file.txt"),
                piece_length=128 * 1024 * 1024,
            )
        # The 64 MiB boundary itself is valid.
        client._stub.DownloadTask.return_value = iter([started_response()])
        client.download(
            "https://example.com/file.txt",
            str(tmp_path / "file2.txt"),
            piece_length=64 * 1024 * 1024,
        )

    def test_invalid_priority(self, client, tmp_path):
        for bad in (-1, 7):
            with pytest.raises(InvalidArgumentError):
                client.download(
                    "https://example.com/file.txt",
                    str(tmp_path / "file.txt"),
                    priority=bad,
                )

    def test_timeout_zero_is_kept(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter([started_response()])
        client.download(
            "https://example.com/file.txt",
            str(tmp_path / "file.txt"),
            timeout=0,
        )
        request = client._stub.DownloadTask.call_args.args[0]
        assert request.download.timeout.seconds == 0

    def test_output_exists(self, client, tmp_path):
        existing = tmp_path / "file.txt"
        existing.write_text("data")
        with pytest.raises(OutputExistsError):
            client.download("https://example.com/file.txt", str(existing))
        client._stub.DownloadTask.assert_not_called()

    def test_invalid_piece_length(self, client, tmp_path):
        with pytest.raises(InvalidArgumentError):
            client.download(
                "https://example.com/file.txt",
                str(tmp_path / "file.txt"),
                piece_length=1024,
            )

    def test_invalid_scheduling_policy(self, client, tmp_path):
        with pytest.raises(InvalidArgumentError):
            client.download(
                "https://example.com/file.txt",
                str(tmp_path / "file.txt"),
                scheduling_policy="never",
            )

    def test_grpc_error(self, client, tmp_path):
        client._stub.DownloadTask.side_effect = FakeRpcError()
        with pytest.raises(DownloadError) as exc_info:
            client.download(
                "https://example.com/file.txt", str(tmp_path / "file.txt")
            )
        assert exc_info.value.code == "INTERNAL"
        assert "backend error" in str(exc_info.value)


class TestHuggingFace:
    def test_single_file(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter([started_response()])
        client.download_huggingface(
            "Qwen/Qwen2.5-0.5B-Instruct",
            filename="config.json",
            output=str(tmp_path / "config.json"),
            revision="v1.0",
            token="hf_token",
        )
        request = client._stub.DownloadTask.call_args.args[0]
        assert request.download.url == "hf://Qwen/Qwen2.5-0.5B-Instruct/config.json"
        assert request.download.hugging_face.revision == "v1.0"
        assert request.download.hugging_face.token == "hf_token"

    def test_default_revision(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter([started_response()])
        client.download_huggingface(
            "Qwen/Qwen2.5-0.5B-Instruct",
            filename="config.json",
            output=str(tmp_path / "config.json"),
        )
        request = client._stub.DownloadTask.call_args.args[0]
        assert request.download.hugging_face.revision == "main"

    def test_repository(self, client, tmp_path):
        root = "hf://Qwen/Qwen2.5-0.5B-Instruct/"
        client._stub.ListTaskEntries.return_value = (
            dfdaemon_pb2.ListTaskEntriesResponse(
                entries=[
                    dfdaemon_pb2.Entry(url=root + "config.json", content_length=100),
                    dfdaemon_pb2.Entry(
                        url=root + "model.safetensors", content_length=1024
                    ),
                ]
            )
        )
        # A list (re-iterable) is needed because the stub is called once per
        # file in repository mode; a single-use iterator would be exhausted.
        client._stub.DownloadTask.side_effect = lambda *a, **k: iter(
            [started_response()]
        )
        result = client.download_huggingface(
            "Qwen/Qwen2.5-0.5B-Instruct",
            output=str(tmp_path / "repo"),
            recursive=True,
        )
        assert client._stub.DownloadTask.call_count == 2
        outputs = sorted(r.output for r in result.files)
        assert outputs == sorted(
            [
                os.path.join(str(tmp_path / "repo"), "config.json"),
                os.path.join(str(tmp_path / "repo"), "model.safetensors"),
            ]
        )

    def test_repository_max_files(self, client, tmp_path):
        root = "hf://org/repo/"
        client._stub.ListTaskEntries.return_value = (
            dfdaemon_pb2.ListTaskEntriesResponse(
                entries=[
                    dfdaemon_pb2.Entry(url=root + f"file-{i}.txt")
                    for i in range(3)
                ]
            )
        )
        with pytest.raises(InvalidArgumentError):
            client.download_huggingface(
                "org/repo",
                output=str(tmp_path / "repo"),
                recursive=True,
                max_files=2,
            )

    def test_repository_include_files(self, client, tmp_path):
        root = "hf://org/repo/"
        client._stub.ListTaskEntries.return_value = (
            dfdaemon_pb2.ListTaskEntriesResponse(
                entries=[
                    dfdaemon_pb2.Entry(url=root + "config.json"),
                    dfdaemon_pb2.Entry(url=root + "model.safetensors"),
                ]
            )
        )
        client._stub.DownloadTask.return_value = iter([started_response()])
        result = client.download_huggingface(
            "org/repo",
            output=str(tmp_path / "repo"),
            recursive=True,
            include_files=["*.json"],
        )
        assert client._stub.DownloadTask.call_count == 1
        assert result.files[0].output.endswith("config.json")

    def test_repository_include_files_globstar(self, client, tmp_path):
        root = "hf://org/repo/"
        client._stub.ListTaskEntries.return_value = (
            dfdaemon_pb2.ListTaskEntriesResponse(
                entries=[
                    dfdaemon_pb2.Entry(url=root + "subdir/config.json"),
                    dfdaemon_pb2.Entry(url=root + "model.safetensors"),
                ]
            )
        )
        client._stub.DownloadTask.return_value = iter([started_response()])
        result = client.download_huggingface(
            "org/repo",
            output=str(tmp_path / "repo"),
            recursive=True,
            include_files=["**/*.json"],
        )
        assert client._stub.DownloadTask.call_count == 1
        assert result.files[0].output.endswith(os.path.join("subdir", "config.json"))

    def test_repository_fail_fast_false_collects_errors(self, client, tmp_path):
        root = "hf://org/repo/"
        client._stub.ListTaskEntries.return_value = (
            dfdaemon_pb2.ListTaskEntriesResponse(
                entries=[
                    dfdaemon_pb2.Entry(url=root + "broken.json"),
                    dfdaemon_pb2.Entry(url=root + "ok.json"),
                ]
            )
        )
        client._stub.DownloadTask.side_effect = [
            FakeRpcError(),
            iter([started_response()]),
        ]
        result = client.download_huggingface(
            "org/repo",
            output=str(tmp_path / "repo"),
            recursive=True,
            fail_fast=False,
            max_concurrent_requests=1,
        )
        assert len(result.files) == 1
        assert len(result.errors) == 1
        assert result.errors[0][0] == root + "broken.json"
        assert isinstance(result.errors[0][1], DownloadError)

    def test_repository_fail_fast_true_raises(self, client, tmp_path):
        root = "hf://org/repo/"
        client._stub.ListTaskEntries.return_value = (
            dfdaemon_pb2.ListTaskEntriesResponse(
                entries=[dfdaemon_pb2.Entry(url=root + "broken.json")]
            )
        )
        client._stub.DownloadTask.side_effect = FakeRpcError()
        with pytest.raises(DownloadError):
            client.download_huggingface(
                "org/repo",
                output=str(tmp_path / "repo"),
                recursive=True,
                max_concurrent_requests=1,
            )


class TestModelScope:
    def test_single_file_default_revision(self, client, tmp_path):
        client._stub.DownloadTask.return_value = iter([started_response()])
        client.download_modelscope(
            "Qwen/Qwen2.5-0.5B-Instruct",
            filename="config.json",
            output=str(tmp_path / "config.json"),
            token="ms_token",
        )
        request = client._stub.DownloadTask.call_args.args[0]
        assert (
            request.download.url
            == "modelscope://Qwen/Qwen2.5-0.5B-Instruct/config.json"
        )
        assert request.download.model_scope.revision == "master"
        assert request.download.model_scope.token == "ms_token"


class TestLifecycle:
    def test_context_manager(self):
        with make_client() as client:
            assert client._stub is not None
