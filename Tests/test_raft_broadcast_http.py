import socket
import threading
import time
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import requests
import uvicorn

from protocols.Raft.node import RaftNode
from protocols.Raft.server import create_app
from protocols.Raft.storage import RaftStorage


def test_http_broadcast():
    with TemporaryDirectory() as directory, ExitStack() as stack, requests.Session() as client:
        client.trust_env = False
        nodes = {}
        listeners = {}
        for node_id in ("node_1", "node_2", "node_3"):
            listener = stack.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            nodes[node_id] = f"http://127.0.0.1:{listener.getsockname()[1]}"
            listeners[node_id] = listener

        def make_node(node_id, database_path, addresses, election_timeout):
            node = RaftNode(node_id, database_path, addresses, election_timeout)
            if node_id == "node_1":
                node.storage.save_state(1, node_id, [], 0)
                node.current_term = 1
                node.voted_for = node_id
                node.current_role = "Leader"
                node.current_leader = node_id
                node.sent_length = {"node_2": 0, "node_3": 0}
                node.acked_length = {"node_2": 0, "node_3": 0}
            elif node_id == "node_2":
                node.current_leader = "node_1"
            return node

        servers = []
        threads = []
        with patch("protocols.Raft.server.RaftNode", side_effect=make_node):
            try:
                for node_id in nodes:
                    app = create_app(node_id, Path(directory) / f"{node_id}.sqlite", nodes, (100, 100))
                    server = uvicorn.Server(uvicorn.Config(app, log_level="error"))
                    thread = threading.Thread(target=server.run, kwargs={"sockets": [listeners[node_id]]})
                    servers.append(server)
                    threads.append(thread)
                    thread.start()
                deadline = time.monotonic() + 10
                while not all(server.started for server in servers) and time.monotonic() < deadline:
                    assert all(thread.is_alive() for thread in threads)
                    time.sleep(0.05)
                assert all(server.started for server in servers)

                response = client.post(f"{nodes['node_3']}/raft/broadcast", json={"msg": "unknown"}, timeout=3)
                assert response.status_code == 503
                assert client.post(f"{nodes['node_1']}/raft/broadcast", json={}, timeout=3).status_code == 422

                for msg in ("first", "second"):
                    response = client.post(f"{nodes['node_2']}/raft/broadcast", json={"msg": msg}, timeout=3)
                    assert response.status_code == 202
                    assert response.json()["leader_id"] == "node_1"
                    assert response.json()["committed"] is False
                status = client.get(f"{nodes['node_1']}/status", timeout=3).json()
                assert status["log_length"] == 2
                assert status["commit_length"] == 0
                assert status["acked_length"] == {"node_1": 2, "node_2": 0, "node_3": 0}

                storage = RaftStorage(Path(directory) / "node_1.sqlite")
                try:
                    assert storage.load_state()[2] == [
                        {"msg": "first", "term": 1}, {"msg": "second", "term": 1}
                    ]
                finally:
                    storage.close()

                follower = client.get(f"{nodes['node_2']}/status", timeout=3).json()
                assert follower["log_length"] == 0
                assert follower["received_replications"] >= 2
                replication = follower["last_replication"]
                assert replication["suffix"][-1]["msg"] == "second"
                assert client.post(f"{nodes['node_2']}/raft/messages", json=replication, timeout=3).status_code == 501

                response = client.post(
                    f"{nodes['node_2']}/raft/broadcast?forwarded=true", json={"msg": "loop"}, timeout=3
                )
                assert response.status_code == 503
                response = client.post(
                    f"{nodes['node_1']}/raft/broadcast", json={"msg": {"operation": "add_task", "task_id": 3}}, timeout=3
                )
                assert response.status_code == 202
                assert response.json()["log_length"] == 3
            finally:
                for server in servers:
                    server.should_exit = True
                for thread in threads:
                    thread.join(timeout=5)
                    assert not thread.is_alive()

    print("Raft HTTP append and forwarding passed; unfinished follower replication returns 501 without changing logs!")


if __name__ == "__main__":
    test_http_broadcast()
