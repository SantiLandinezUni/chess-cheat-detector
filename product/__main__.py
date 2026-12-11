"""`python -m product`: serve Fair-Play Review at http://127.0.0.1:8000 (local only).

Not on the cluster: the login node is shared and compute nodes are for batch jobs (CLAUDE.md).
"""

import logging
import socket
import sys

import uvicorn

from product.settings import load_settings


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if socket.gethostname().split(".")[0] in {"rust", "fortran", "haskell", "julia"}:
        logging.getLogger("product").error("refusing to start a server on the cluster; run it on your laptop")
        sys.exit(1)
    server = load_settings()["server"]
    uvicorn.run("product.app:app", host=server["host"], port=int(server["port"]), log_level="info")


if __name__ == "__main__":
    main()
