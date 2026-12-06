import socket
import time
from contextlib import ExitStack
from multiprocessing import Process
from pathlib import Path
from urllib.parse import urlsplit

import uvicorn

from protocols.Raft.server import create_app


nodes = {
    "node_1": "http://127.0.0.1:8011",
    "node_2": "http://127.0.0.1:8012",
    "node_3": "http://127.0.0.1:8013",
}


def run_node(node_id, database_path, nodes, listener, election_timeout=(3, 5), task_timeout=30, max_attempts=3):
    app = create_app(node_id, database_path, nodes, election_timeout, task_timeout=task_timeout, max_attempts=max_attempts)
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
    server.run(sockets=[listener])


def main():
    directory = Path(__file__).resolve().parents[2] / "data" / "raft"
    directory.mkdir(parents=True, exist_ok=True)
    processes = []
    with ExitStack() as stack:
        listeners = {}
        for node_id, url in nodes.items():
            address = urlsplit(url)
            listener = stack.enter_context(socket.socket())
            listener.bind((address.hostname, address.port))
            listener.listen()
            listeners[node_id] = listener
        try:
            for node_id, url in nodes.items():
                process = Process(
                    target=run_node,
                    args=(node_id, directory / f"{node_id}.sqlite", nodes, listeners[node_id]),
                    name=node_id,
                )
                process.start()
                processes.append(process)
                print(f"Started {node_id} at {url} (PID {process.pid})", flush=True)
            while True:
                if any(not process.is_alive() for process in processes):
                    raise RuntimeError("A Raft node stopped")
                time.sleep(0.2)
        finally:
            for process in processes:
                if process.is_alive():
                    process.terminate()
            for process in processes:
                process.join()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Raft nodes stopped")
