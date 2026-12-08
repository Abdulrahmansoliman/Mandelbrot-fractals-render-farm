import socket
from pathlib import Path

import uvicorn

from cluster.manager import ClusterManager
from cluster.server import create_app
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
):
    if mode == "raft":
        nodes = raft_nodes
    else:
        nodes = {"node_1": "http://127.0.0.1:8000"}

    database_dir = Path(__file__).resolve().parent / "data" / "raft"
    manager = ClusterManager(
        nodes=nodes,
        database_dir=database_dir,
        worker_count=worker_count,
        mode=mode,
        job=job,
        task_timeout=task_timeout,
        events_root=database_dir.parent / "events",
    )
    app = create_app(manager)

    with socket.socket() as listener:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        listener.bind((host, port))
        listener.listen()
        server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
        print(f"Cluster controls at http://{host}:{listener.getsockname()[1]}/docs. Press Ctrl+C to stop.", flush=True)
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
