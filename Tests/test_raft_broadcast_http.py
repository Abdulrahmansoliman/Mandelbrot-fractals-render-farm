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
from Tests.test_raft_cluster import read_history


def wait_for_commit(client, url, length):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        response = client.get(f"{url}/status", timeout=3)
        response.raise_for_status()
        status = response.json()
        if status["commit_length"] >= length:
            return read_history(client, url)
        time.sleep(0.05)
    raise AssertionError(f"{url} did not commit {length} entries")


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
                node.acked_length = {"node_1": 0, "node_2": 0, "node_3": 0}
                node.replication_deadline = float("inf")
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

                for length, msg in enumerate(("first", "second"), start=1):
                    response = client.post(f"{nodes['node_2']}/raft/broadcast", json={"msg": msg}, timeout=3)
                    assert response.status_code == 202
                    assert response.json()["leader_id"] == "node_1"
                    assert response.json()["log_length"] == length
                    for url in nodes.values():
                        wait_for_commit(client, url, length)
                status = read_history(client, nodes["node_1"])
                assert status["log_length"] == 2
                assert status["commit_length"] == 2
                assert status["delivered_messages"] == ["first", "second"]
                assert status["acked_length"] == {"node_1": 2, "node_2": 2, "node_3": 2}
                assert status["sent_length"] == {"node_2": 2, "node_3": 2}
                assert status["last_replication_result"]["success"] is True
                assert status["last_replication_result"]["ack"] == 2

                storage = RaftStorage(Path(directory) / "node_1.sqlite")
                try:
                    assert storage.load_state()[2:] == ([
                        {"msg": "first", "term": 1}, {"msg": "second", "term": 1}
                    ], 2)
                finally:
                    storage.close()

                for node_id in ("node_2", "node_3"):
                    follower = wait_for_commit(client, nodes[node_id], 2)
                    assert follower["delivered_messages"] == ["first", "second"]
                    storage = RaftStorage(Path(directory) / f"{node_id}.sqlite")
                    try:
                        assert storage.load_state()[2:] == ([
                            {"msg": "first", "term": 1}, {"msg": "second", "term": 1}
                        ], 2)
                    finally:
                        storage.close()

                follower = read_history(client, nodes["node_2"])
                assert follower["log_length"] == 2
                assert follower["delivered_messages"] == ["first", "second"]
                assert follower["received_replications"] >= 2
                replication = follower["last_replication"]
                assert replication["leader_commit"] == 2
                assert client.post(f"{nodes['node_2']}/raft/messages", json=replication, timeout=3).status_code == 202
                assert client.get(f"{nodes['node_2']}/status", timeout=3).json()["log_length"] == 2

                response = client.post(
                    f"{nodes['node_2']}/raft/broadcast?forwarded=true", json={"msg": "loop"}, timeout=3
                )
                assert response.status_code == 503
                response = client.post(
                    f"{nodes['node_1']}/raft/broadcast", json={"msg": {"operation": "add_task", "task_id": 3}}, timeout=3
                )
                assert response.status_code == 202
                assert response.json()["log_length"] == 3

                delivered = ["first", "second", {"operation": "add_task", "task_id": 3}]
                for node_id in nodes:
                    status = wait_for_commit(client, nodes[node_id], 3)
                    assert status["delivered_messages"] == delivered

                replication["leader_commit"] = 2
                for _ in range(2):
                    response = client.post(f"{nodes['node_2']}/raft/messages", json=replication, timeout=3)
                    assert response.status_code == 202
                    follower = read_history(client, nodes["node_2"])
                    assert follower["log_length"] == 3
                    assert follower["commit_length"] == 3
                    assert follower["delivered_messages"] == delivered
            finally:
                for server in servers:
                    server.should_exit = True
                for thread in threads:
                    thread.join(timeout=5)
                    assert not thread.is_alive()

    print("Raft HTTP forwarding, majority commitment, durable state and ordered delivery tests passed!")


def test_http_catchup():
    with TemporaryDirectory() as directory, ExitStack() as stack, requests.Session() as client:
        client.trust_env = False
        logs = [{"msg": index, "term": 1 if index < 100 else 4} for index in range(1000)]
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
            initial_logs = logs
            if node_id == "node_2":
                initial_logs = logs[:100]
            elif node_id == "node_3":
                initial_logs = logs[:100] + [
                    {"msg": f"old-{index}", "term": 3} for index in range(100, 1000)
                ]
            node.storage.save_state(5, "node_1", initial_logs, 0)
            node.recover_crash()
            if node_id == "node_1":
                node.current_role = "Leader"
                node.current_leader = node_id
                node.sent_length = {"node_2": 1000, "node_3": 1000}
                node.acked_length = {"node_1": 1000, "node_2": 0, "node_3": 0}
                node.replication_deadline = float("inf")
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

                response = client.post(f"{nodes['node_1']}/raft/broadcast", json={"msg": "new"}, timeout=5)
                assert response.status_code == 202
                assert response.json()["log_length"] == 1001

                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    status = client.get(f"{nodes['node_1']}/status", timeout=3).json()
                    if status["acked_length"] == {"node_1": 1001, "node_2": 1001, "node_3": 1001}:
                        break
                    time.sleep(0.05)
                else:
                    raise AssertionError("Scheduled replication retries did not repair follower logs")
                assert status["sent_length"] == {"node_2": 1001, "node_3": 1001}
                assert status["commit_length"] == 1001
                assert read_history(client, nodes["node_1"])["delivered_messages"] == list(range(1000)) + ["new"]
                for node_id in ("node_2", "node_3"):
                    follower = wait_for_commit(client, nodes[node_id], 1001)
                    assert follower["delivered_messages"] == list(range(1000)) + ["new"]
                    storage = RaftStorage(Path(directory) / f"{node_id}.sqlite")
                    try:
                        assert storage.load_state()[2:] == (logs + [{"msg": "new", "term": 5}], 1001)
                    finally:
                        storage.close()
            finally:
                for server in servers:
                    server.should_exit = True
                for thread in threads:
                    thread.join(timeout=5)
                    assert not thread.is_alive()

    print("Raft HTTP retries repaired both short and conflicting follower logs and recorded acknowledgements!")


if __name__ == "__main__":
    test_http_broadcast()
    test_http_catchup()
