"""Generate Python gRPC code from the upstream Dragonfly protos.

Usage:
    pip install grpcio-tools
    python scripts/generate_proto.py

The proto files in proto/ are fetched from https://github.com/dragonflyoss/api
(canonical location of the Dragonfly API definition). After generation, the
absolute imports in the generated files are rewritten to relative imports so
they can live inside the dfget package.
"""

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROTO_DIR = ROOT / "proto"
OUT_DIR = ROOT / "src" / "dfget" / "_proto"
PROTOS = ["common.proto", "errordetails.proto", "dfdaemon.proto"]


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "__init__.py").touch()

    cmd = [
        sys.executable,
        "-m",
        "grpc_tools.protoc",
        f"-I{PROTO_DIR}",
        f"--python_out={OUT_DIR}",
        f"--grpc_python_out={OUT_DIR}",
        *(str(PROTO_DIR / name) for name in PROTOS),
    ]
    subprocess.run(cmd, check=True)

    # protoc generates absolute imports like `import common_pb2 as common__pb2`.
    # Rewrite them to package-relative imports.
    pattern = re.compile(r"^import (\w+_pb2)( as \w+)?$", re.MULTILINE)
    for path in OUT_DIR.glob("*.py"):
        text = path.read_text(encoding="utf-8")
        rewritten = pattern.sub(r"from . import \1\2", text)
        if rewritten != text:
            path.write_text(rewritten, encoding="utf-8")
            print(f"rewrote imports in {path.name}")

    print(f"generated gRPC code into {OUT_DIR}")


if __name__ == "__main__":
    main()
