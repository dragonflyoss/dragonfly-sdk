# client-request (Python)

Python request library for the Dragonfly client. It is a gRPC client of the
local **dfdaemon**, mirroring the `dfget` CLI
([reference](https://github.com/dragonflyoss/client/blob/main/dragonfly-client/src/bin/dfget/main.rs))
so AI developers can use P2P-accelerated downloads directly from Python.

Tracking issue: [dragonflyoss/dragonfly#4421](https://github.com/dragonflyoss/dragonfly/issues/4421).

```
your Python code  ->  dfget Python SDK  ->  dfdaemon (gRPC over Unix socket)  ->  P2P network / source
```

The library does **not** re-implement P2P downloading. It builds a
`DownloadTaskRequest`, streams `DownloadTaskResponse` messages
(started / piece-finished) and reports progress; dfdaemon downloads the file
and hard links (or copies) it to the output path.

## Features

- HTTP/HTTPS single file download (headers, digest verification, tags,
  piece length, scheduling policy, ...).
- HuggingFace Hub: single file or whole repository (`hf://` URLs), with
  `revision`, `token` and `base_url` (mirror) support.
- ModelScope Hub: single file or whole repository (`modelscope://` URLs).
- Repository downloads: recursive entry listing, `include_files` glob
  filtering, `max_files` limit and concurrent downloads.
- Progress callbacks and structured exceptions.

Object storage (S3/GCS/OSS/...), HDFS and OpenCSG are on the roadmap.

## Prerequisites

A running **dfdaemon** on the same machine, listening on
`unix:///var/run/dragonfly/dfdaemon.sock` (the default, configurable via
`download.server.socketPath`). dfdaemon runs on Linux; see the
[Dragonfly documentation](https://d7y.io/docs/next/getting-started/installation/)
for deployment options.

## Installation

```bash
pip install -e ".[dev]"
```

## Quick start

```python
from dfget import DfgetClient

with DfgetClient() as client:
    # HTTP single file.
    result = client.download(
        "https://example.com/file.tar.gz",
        "/tmp/file.tar.gz",
        overwrite=True,
        on_progress=lambda p: print(f"{p.downloaded}/{p.total} bytes"),
    )

    # HuggingFace single file.
    client.download_huggingface(
        "Qwen/Qwen2.5-0.5B-Instruct",
        filename="config.json",
        output="/tmp/config.json",
    )

    # HuggingFace whole repository.
    client.download_huggingface(
        "Qwen/Qwen2.5-0.5B-Instruct",
        output="/tmp/qwen/",
        recursive=True,
        include_files=["*.json", "*.safetensors"],
    )
```

More runnable scripts are in [examples/](examples/).

## Development

```bash
# Regenerate gRPC code after updating the protos in proto/.
python scripts/generate_proto.py

# Unit tests (no dfdaemon required, the gRPC stub is mocked).
pytest

# Integration tests against a real dfdaemon (Linux only).
export DFGET_HF_BASE_URL=https://hf-mirror.com   # optional mirror
pytest tests/test_integration.py -v
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the project layout and PR flow.

## License

Apache License 2.0, same as Dragonfly. See [LICENSE](LICENSE).
