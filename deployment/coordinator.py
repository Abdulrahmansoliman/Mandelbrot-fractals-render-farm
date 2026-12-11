import json
import os
import socket
from pathlib import Path

import uvicorn

from protocols.Raft.server import create_app
from deployment.storage import lock_database


def main():
    settings = json.loads(os.environ["FARM_CONFIG"])
    Path("/data").mkdir(exist_ok=True)
    if settings["mode"] == "single":
        from cluster.manager import run_single_node

        with socket.socket() as listener:
            listener.bind(("0.0.0.0", 8000))
            listener.listen()
            run_single_node(settings["job"], listener, settings["task_timeout"] * settings["speed_factor"],
                            "/events", settings["run_id"])
        return
    app = create_app(
        settings["node_id"], "/data/node.sqlite", settings["peers"],
        task_timeout=settings["task_timeout"], event_dir="/events", run_id=settings["run_id"],
        network_path="/events/network.json", speed_factor=settings["speed_factor"],
        client_nodes=settings["client_nodes"],
    )
    with lock_database("/data"):
        uvicorn.run(app, host="0.0.0.0", port=8000, log_level="warning")


if __name__ == "__main__":
    main()
