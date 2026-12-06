import asyncio
import socket
from contextlib import ExitStack
from multiprocessing import Process
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

import requests

from protocols.Raft.run import run_node
from protocols.Raft.server import create_app
from Tests.test_raft_cluster import wait_for_leader, wait_for_status
from Tests.test_raft_coordinator import make_job


async def test_follower_application_and_startup_recovery():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        nodes = {"node_1": "http://127.0.0.1:8011", "node_2": "http://127.0.0.1:8012"}
        app = create_app("node_2", path, nodes, (100, 100))
        async with app.router.lifespan_context(app):
            node = app.state.node
            node.transport = Mock()
            coordinator = app.state.coordinator
            entry = {"msg": {"type": "CREATE_JOB", "job": make_job()}, "term": 1}
            await node.receive_log_request("node_1", 1, 0, 0, 0, [entry])
            assert len(node.logs) == 1
            assert node.commit_length == coordinator.applied_length == 0
            assert coordinator.queue.tasks == {}

            await node.receive_log_request("node_1", 1, 1, 1, 1, [])
            assert coordinator.job == make_job()
            assert list(coordinator.queue.pending) == [0, 1]
            assert coordinator.applied_length == node.commit_length == 1

            await node.receive_log_request("node_1", 1, 1, 1, 1, [])
            assert list(coordinator.queue.pending) == [0, 1]
            uncommitted = {"msg": {"type": "CREATE_JOB", "job": dict(make_job(), width=300)}, "term": 1}
            await node.receive_log_request("node_1", 1, 1, 1, 1, [uncommitted])
            assert len(node.logs) == 2
            assert coordinator.applied_length == 1

        recovered_app = create_app("node_2", path, nodes, (100, 100))
        async with recovered_app.router.lifespan_context(recovered_app):
            recovered = recovered_app.state.coordinator
            assert recovered_app.state.node.current_role == "Follower"
            assert recovered.job == make_job()
            assert recovered.applied_length == 1
            assert list(recovered.queue.pending) == [0, 1]
    print("Followers apply jobs only when commitment arrives, and startup replays only the committed history!")


def test_job_submission_cluster():
    with TemporaryDirectory() as directory, ExitStack() as stack, requests.Session() as client:
        client.trust_env = False
        nodes = {}
        listeners = {}
        processes = {}
        for node_id in ("node_1", "node_2", "node_3"):
            listener = stack.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            nodes[node_id] = f"http://127.0.0.1:{listener.getsockname()[1]}"
            listeners[node_id] = listener

        def launch(node_id):
            process = Process(
                target=run_node,
                args=(node_id, Path(directory) / f"{node_id}.sqlite", nodes, listeners[node_id]),
            )
            process.start()
            processes[node_id] = process

        def wait_for_queues(expected_job, length, active_nodes):
            for node_id, url in active_nodes.items():
                state = wait_for_status(
                    client, url,
                    lambda state: state["commit_length"] >= length
                    and state["coordinator"]["applied_length"] == state["commit_length"],
                    [processes[name] for name in active_nodes],
                )
                assert state["coordinator"]["job"] == expected_job
                assert state["coordinator"]["tasks"] == {
                    "PENDING": {"count": 6, "tasks": list(range(6))},
                    "RUNNING": {"count": 0, "tasks": []},
                    "COMPLETED": {"count": 0, "tasks": []},
                    "FAILED": {"count": 0, "tasks": []},
                }, node_id

        try:
            for node_id in nodes:
                launch(node_id)
            leader = wait_for_leader(client, nodes, list(processes.values()))
            leader_id = leader["node_id"]
            leader_url = nodes[leader_id]
            job = dict(make_job(), width=201, height=101)
            follower_id = next(node_id for node_id in nodes if node_id != leader_id)

            response = client.post(f"{nodes[follower_id]}/jobs", json=job, timeout=3)
            assert response.status_code == 503
            assert response.json()["detail"]["leader_url"] == leader_url

            for invalid in ({}, dict(job, tile_size=0), dict(job, width=1), dict(job, real_min=5)):
                assert client.post(f"{leader_url}/jobs", json=invalid, timeout=3).status_code == 422
            assert client.get(f"{leader_url}/status", timeout=3).json()["log_length"] == 0

            response = client.post(
                f"{leader_url}/raft/broadcast", json={"msg": {"type": "CREATE_JOB", "job": job}}, timeout=3
            )
            assert response.status_code == 400
            response = client.post(f"{leader_url}/raft/broadcast", json={"msg": {"type": []}}, timeout=3)
            assert response.status_code == 202

            response = client.post(f"{leader_url}/jobs", json=job, timeout=8)
            assert response.status_code == 200, response.text
            result = response.json()
            assert result["committed"] is True
            assert result["job"] == job
            assert result["task_count"] == 6
            wait_for_queues(job, result["log_length"], nodes)
            print("[TEST] The submitted job created the same six pending tiles on all three nodes", flush=True)

            response = client.post(f"{leader_url}/jobs", json=job, timeout=8)
            assert response.status_code == 200
            assert response.json()["committed"] is True
            assert response.json()["task_count"] == 6
            response = client.post(f"{leader_url}/jobs", json=dict(job, width=300), timeout=8)
            assert response.status_code == 409
            length = client.get(f"{leader_url}/status", timeout=3).json()["commit_length"]
            wait_for_queues(job, length, nodes)

            print(f"[TEST] Killing leader {leader_id}; the surviving queues must keep the job", flush=True)
            processes[leader_id].terminate()
            processes[leader_id].join(timeout=5)
            assert not processes[leader_id].is_alive()
            address = listeners[leader_id].getsockname()
            listeners[leader_id].close()

            surviving_nodes = {node_id: url for node_id, url in nodes.items() if node_id != leader_id}
            replacement = wait_for_leader(
                client, surviving_nodes,
                [processes[node_id] for node_id in surviving_nodes],
                minimum_term=leader["current_term"] + 1,
            )
            response = client.post(f"{nodes[replacement['node_id']]}/jobs", json=job, timeout=8)
            assert response.status_code == 200, response.text
            assert response.json()["committed"] is True
            length = response.json()["log_length"]
            wait_for_queues(job, length, surviving_nodes)
            print("[TEST] The replacement leader accepted the retry without duplicating any tiles", flush=True)

            listener = stack.enter_context(socket.socket())
            listener.bind(address)
            listener.listen()
            listeners[leader_id] = listener
            launch(leader_id)
            wait_for_leader(client, nodes, list(processes.values()), minimum_term=replacement["current_term"])
            wait_for_queues(job, length, nodes)
            print("[TEST] The restarted node rebuilt its queue and caught up automatically", flush=True)
        finally:
            for process in processes.values():
                if process.is_alive():
                    process.terminate()
            for process in processes.values():
                process.join(timeout=5)
                assert not process.is_alive()
    print("Job submission, validation, follower queues, retries, leader failure and restart recovery passed!")


if __name__ == "__main__":
    asyncio.run(test_follower_application_and_startup_recovery())
    test_job_submission_cluster()
