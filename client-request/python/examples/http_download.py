"""Download a single file over HTTP through Dragonfly P2P.

Prerequisite: a running dfdaemon on this machine, listening on
unix:///var/run/dragonfly/dfdaemon.sock (or set DFGET_ENDPOINT).

Run:
    python examples/http_download.py https://example.com/file.txt /tmp/file.txt
"""

import sys

from dfget import DfgetClient


def main() -> None:
    url = sys.argv[1] if len(sys.argv) > 1 else "https://example.com/"
    output = sys.argv[2] if len(sys.argv) > 2 else "/tmp/dfget-example.html"

    with DfgetClient() as client:
        result = client.download(
            url,
            output,
            overwrite=True,
            on_progress=lambda p: print(
                f"\r{p.downloaded}/{p.total} bytes "
                f"({p.finished_pieces}/{p.total_pieces} pieces)",
                end="",
            ),
        )
    print(f"\ndownloaded to {result.output} (task id: {result.task_id})")


if __name__ == "__main__":
    main()
