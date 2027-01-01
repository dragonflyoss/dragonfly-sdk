"""Download a model from HuggingFace Hub through Dragonfly P2P.

Run:
    # Single file.
    python examples/huggingface_download.py

    # Whole repository (set recursive=True below).
"""

from dfget import DfgetClient

REPO_ID = "Qwen/Qwen2.5-0.5B-Instruct"


def main() -> None:
    with DfgetClient() as client:
        # 1. Download a single file.
        result = client.download_huggingface(
            REPO_ID,
            filename="config.json",
            output="/tmp/hf-config.json",
            revision="main",
            # token="hf_xxx",  # Only needed for gated/private repositories.
            # base_url="https://hf-mirror.com",  # If huggingface.co is unreachable.
            overwrite=True,
        )
        print(f"single file: {result.output} ({result.content_length} bytes)")

        # 2. Download the whole repository (up to max_files files).
        repo = client.download_huggingface(
            REPO_ID,
            output="/tmp/hf-qwen/",
            recursive=True,
            include_files=["*.json", "*.safetensors"],
            max_files=50,
            max_concurrent_requests=5,
            overwrite=True,
        )
        print(f"repository: {len(repo.files)} files -> {repo.output}")
        if repo.errors:
            print(f"failed files: {len(repo.errors)}")


if __name__ == "__main__":
    main()
