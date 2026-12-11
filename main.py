import errno
import socket
from pathlib import Path

import uvicorn

from cluster.runtime import create_manager
from cluster.server import create_app
from dashboard.auth import read_credentials
from protocols.Raft.run import nodes as raft_nodes


job = {
    "width": 800,
    "height": 600,
    "real_min": -2.0,
    "real_max": 1.0,
    "imag_min": -1.125,
    "imag_max": 1.125,
    "max_iterations": 100,
    "tile_size": 100,
}


def main(
    mode="raft",
    worker_count=3,
    host="127.0.0.1",
    port=8080,
    task_timeout=30,
    database_dir=None,
    execution="local",
    node_addresses=None,
    initial_job=None,
):
    try:
        read_credentials(required=True)
    except ValueError as error:
        raise SystemExit(str(error)) from None
    if mode == "raft":
        nodes = raft_nodes
    else:
        nodes = {"node_1": "http://127.0.0.1:8000"}
    if node_addresses is not None:
        nodes = node_addresses

    if database_dir is None:
        database_dir = Path(__file__).resolve().parent / "data" / "raft"
    database_dir = Path(database_dir).resolve()
    with socket.socket() as listener:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind((host, port))
        except OSError as error:
            if error.errno != errno.EADDRINUSE and getattr(error, "winerror", None) != 10048:
                raise
            raise SystemExit(
                f"Cannot start: {host}:{port} is already in use.\n"
                "If another render farm is running, press Ctrl+C in its terminal, "
                "then run this launcher again."
            ) from None
        listener.listen()
        manager = create_manager(
            execution=execution,
            nodes=nodes,
            database_dir=database_dir,
            worker_count=worker_count,
            mode=mode,
            job=job if initial_job is None else initial_job,
            task_timeout=task_timeout,
            events_root=database_dir.parent / "events",
        )
        app = create_app(manager, auto_start=False)
        server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
        print(f"Dashboard at http://{host}:{listener.getsockname()[1]}/. API docs at /docs. Press Ctrl+C to stop.", flush=True)
        server.run(sockets=[listener])


if __name__ == "__main__":
    try:
        main(
            mode="raft",
            worker_count=3,
            host="127.0.0.1",
            port=8080,
            task_timeout=30,
        )
    except KeyboardInterrupt:
        print("Render farm stopped")
