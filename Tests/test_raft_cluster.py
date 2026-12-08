import socket
import time
from contextlib import ExitStack
from multiprocessing import Process
from pathlib import Path
from tempfile import TemporaryDirectory

import requests

from protocols.Raft.run import run_node
from protocols.Raft.storage import RaftStorage


def read_history(client, url):
    response = client.get(f"{url}/status?include_history=true", timeout=10)
    response.raise_for_status()
    return response.json()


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


def wait_for_leader(client, nodes, processes, minimum_term=1):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        assert all(process.is_alive() for process in processes), "A node exited unexpectedly"
        try:
            states = {node_id: client.get(f"{url}/status", timeout=1).json() for node_id, url in nodes.items()}
            leaders = [state for state in states.values() if state["current_role"] == "Leader"]
            if len(leaders) == 1:
                leader = leaders[0]
                if leader["current_term"] >= minimum_term and all(
                    state["current_leader"] == leader["node_id"]
                    and state["current_term"] == leader["current_term"]
                    for state in states.values()
                ):
                    assert len(leader["votes_received"]) >= 2
                    return leader
        except requests.RequestException:
            pass
        time.sleep(0.1)
    raise AssertionError("Nodes did not agree on a leader")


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
                args=(node_id, Path(directory) / f"{node_id}.sqlite", nodes, listeners[node_id], (3, 5)),
            )
            process.start()
            return process

        try:
            for node_id in nodes:
                processes.append(launch(node_id))

            leader = wait_for_leader(client, nodes, processes)
            leader_id = leader["node_id"]
            print(f"[TEST] Elected {leader_id} in term {leader['current_term']}; checking stable leadership", flush=True)
            time.sleep(6)
            stable = wait_for_leader(client, nodes, processes)
            assert stable["node_id"] == leader_id
            assert stable["current_term"] == leader["current_term"]
            assert stable["received_replication_results"] > 0
            assert stable["last_replication_result"]["success"] is True

            response = client.post(f"{nodes[leader_id]}/raft/messages", json={}, timeout=3)
            assert response.status_code == 422

            response = client.post(f"{nodes[leader_id]}/raft/broadcast", json={"msg": "before crash"}, timeout=3)
            assert response.status_code == 202
            assert response.json()["log_length"] == 1
            for url in nodes.values():
                status = wait_for_status(client, url, lambda state: state["commit_length"] == 1, processes)
                assert read_history(client, url)["delivered_messages"] == ["before crash"]
            print("[TEST] All three nodes committed 'before crash'", flush=True)

            leader_index = list(nodes).index(leader_id)
            print(f"[TEST] Killing leader {leader_id}; requests to it may fail until it restarts", flush=True)
            processes[leader_index].terminate()
            processes[leader_index].join(timeout=5)
            assert not processes[leader_index].is_alive()
            address = listeners[leader_id].getsockname()
            listeners[leader_id].close()
            storage = RaftStorage(Path(directory) / f"{leader_id}.sqlite")
            try:
                saved_term, saved_vote, logs, committed = storage.load_state()
                assert saved_term == leader["current_term"]
                assert saved_vote == leader_id
                assert committed == 1
                assert logs == [{"msg": "before crash", "term": saved_term}]
            finally:
                storage.close()

            surviving = [process for index, process in enumerate(processes) if index != leader_index]
            surviving_nodes = {node_id: url for node_id, url in nodes.items() if node_id != leader_id}
            replacement = wait_for_leader(client, surviving_nodes, surviving, minimum_term=saved_term + 1)
            assert read_history(client, nodes[replacement["node_id"]])["delivered_messages"] == ["before crash"]
            print(f"[TEST] Elected replacement {replacement['node_id']} in term {replacement['current_term']}", flush=True)
            response = client.post(
                f"{nodes[replacement['node_id']]}/raft/broadcast", json={"msg": "after crash"}, timeout=5
            )
            assert response.status_code == 202
            assert response.json()["log_length"] == 2
            for url in surviving_nodes.values():
                status = wait_for_status(client, url, lambda state: state["commit_length"] == 2, surviving)
                assert read_history(client, url)["delivered_messages"] == ["before crash", "after crash"]
            print("[TEST] Both surviving nodes committed 'after crash'", flush=True)

            listener = stack.enter_context(socket.socket())
            listener.bind(address)
            listener.listen()
            listeners[leader_id] = listener
            print(f"[TEST] Restarting {leader_id} using its saved SQLite database", flush=True)
            processes[leader_index] = launch(leader_id)
            agreed = wait_for_leader(client, nodes, processes, minimum_term=replacement["current_term"])
            status = wait_for_status(
                client, nodes[leader_id],
                lambda state: state["current_term"] == agreed["current_term"]
                and state["current_role"] == "Follower"
                and state["current_leader"] == agreed["node_id"]
                and state["received_replications"] > 0
                and state["commit_length"] == 2,
                processes,
            )
            assert status["current_leader"] == agreed["node_id"]
            assert read_history(client, nodes[leader_id])["delivered_messages"] == ["before crash", "after crash"]
            storage = RaftStorage(Path(directory) / f"{leader_id}.sqlite")
            try:
                assert storage.load_state()[3] == 2
                assert [entry["msg"] for entry in storage.load_state()[2]] == ["before crash", "after crash"]
            finally:
                storage.close()
            print(f"[TEST] {leader_id} caught up and saved both committed messages", flush=True)
        finally:
            print("[TEST] Stopping test nodes", flush=True)
            for process in processes:
                if process.is_alive():
                    process.terminate()
            for process in processes:
                process.join(timeout=5)
                assert not process.is_alive()

    print("Raft committed messages survived a leader crash, the replacement committed new work, and the restarted node caught up!")


if __name__ == "__main__":
    test_cluster()
