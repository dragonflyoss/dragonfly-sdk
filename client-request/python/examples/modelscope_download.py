"""Download a model from ModelScope Hub through Dragonfly P2P.

Run:
    python examples/modelscope_download.py
"""

from dfget import DfgetClient

REPO_ID = "Qwen/Qwen2.5-0.5B-Instruct"


def main() -> None:
    with DfgetClient() as client:
        # 1. Download a single file.
        result = client.download_modelscope(
            REPO_ID,
            filename="config.json",
            output="/tmp/ms-config.json",
            revision="master",
            # token="ms_xxx",  # Only needed for private repositories.
            overwrite=True,
        )
        print(f"single file: {result.output} ({result.content_length} bytes)")

        # 2. Download the whole repository.
        repo = client.download_modelscope(
            REPO_ID,
            output="/tmp/ms-qwen/",
            recursive=True,
            max_files=50,
            max_concurrent_requests=5,
            overwrite=True,
        )
        print(f"repository: {len(repo.files)} files -> {repo.output}")
        if repo.errors:
            print(f"failed files: {len(repo.errors)}")


if __name__ == "__main__":
    main()
