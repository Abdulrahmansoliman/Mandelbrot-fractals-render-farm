import socket
import time
from contextlib import ExitStack
from multiprocessing import Process
from pathlib import Path
from tempfile import TemporaryDirectory

import requests

from protocols.Raft.run import run_node
from protocols.Raft.storage import RaftStorage


def wait_for_status(client, url, condition, processes, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        assert all(process.is_alive() for process in processes), "A node exited unexpectedly"
        try:
            response = client.get(f"{url}/status", timeout=1)
            response.raise_for_status()
            status = response.json()
            if condition(status):
                return status
        except requests.RequestException:
            pass
        time.sleep(0.1)
    raise AssertionError(f"Timed out waiting for {url}")


def test_cluster():
    with TemporaryDirectory() as directory, ExitStack() as stack, requests.Session() as client:
        client.trust_env = False
        nodes = {}
        listeners = {}
        for node_id in ["node_1", "node_2", "node_3"]:
            listener = stack.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            nodes[node_id] = f"http://127.0.0.1:{listener.getsockname()[1]}"
            listeners[node_id] = listener

        processes = []

        def launch(node_id):
            process = Process(
                target=run_node,
                args=(node_id, Path(directory) / f"{node_id}.sqlite", nodes, listeners[node_id], (0.4, 0.6)),
            )
            process.start()
            return process

        try:
            for node_id in nodes:
                processes.append(launch(node_id))

            for node_id, url in nodes.items():
                status = wait_for_status(
                    client, url,
                    lambda state: state["current_term"] >= 2 and state["received_results"] > 0,
                    processes,
                )
                assert status["current_role"] in ("Follower", "Candidate", "Leader")
                assert status["voted_for"] in nodes or status["voted_for"] is None
                if status["current_role"] == "Leader":
                    assert status["current_leader"] == node_id
                    assert len(status["votes_received"]) >= 2

            leader = wait_for_status(
                client, nodes["node_1"], lambda state: state["current_role"] == "Leader", processes
            )
            assert leader["current_leader"] == "node_1"
            assert len(leader["votes_received"]) >= 2

            response = client.post(f"{nodes['node_2']}/raft/messages", json={
                "message_type": "RequestVote", "node_id": "node_1",
                "current_term": 9999, "log_length": 0, "last_term": 0,
            }, timeout=3)
            assert response.status_code == 202
            assert response.json() == {"received": True, "vote_processed": True}
            status = client.get(f"{nodes['node_1']}/status", timeout=3).json()
            assert status["last_result"] == {
                "message_type": "RequestVoteResult", "node_id": "node_2",
                "current_term": 9999, "vote_granted": True,
            }
            response = client.post(f"{nodes['node_2']}/raft/messages", json={}, timeout=3)
            assert response.status_code == 422

            processes[0].terminate()
            processes[0].join(timeout=5)
            assert not processes[0].is_alive()
            address = listeners["node_1"].getsockname()
            listeners["node_1"].close()
            storage = RaftStorage(Path(directory) / "node_1.sqlite")
            try:
                saved_term, saved_vote, logs, committed = storage.load_state()
                assert saved_term >= 2
                assert saved_vote in nodes or saved_vote is None
            finally:
                storage.close()

            surviving = processes[1:]
            current = client.get(f"{nodes['node_2']}/status", timeout=3).json()["current_term"]
            wait_for_status(client, nodes["node_2"], lambda state: state["current_term"] > current, surviving)

            listener = stack.enter_context(socket.socket())
            listener.bind(address)
            listener.listen()
            listeners["node_1"] = listener
            processes[0] = launch("node_1")
            status = wait_for_status(
                client, nodes["node_1"],
                lambda state: state["current_term"] > saved_term and state["received_requests"] > 0,
                processes,
            )
            assert status["voted_for"] in nodes or status["voted_for"] is None
            assert status["current_role"] in ("Follower", "Candidate", "Leader")
        finally:
            for process in processes:
                if process.is_alive():
                    process.terminate()
            for process in processes:
                process.join(timeout=5)
                assert not process.is_alive()

    print("Three real Raft processes exchanged votes, elected a leader and recovered persisted state after a crash!")


if __name__ == "__main__":
    test_cluster()
