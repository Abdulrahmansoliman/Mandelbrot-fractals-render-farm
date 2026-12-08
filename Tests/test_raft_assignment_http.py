import socket
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from multiprocessing import Process
from pathlib import Path
from tempfile import TemporaryDirectory

import requests

from protocols.Raft.run import run_node
from Tests.test_raft_cluster import wait_for_leader, wait_for_status
from Tests.test_raft_coordinator import make_job


def test_assignment_cluster():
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
                kwargs={"task_timeout": 300},
            )
            process.start()
            processes[node_id] = process

        def stop(node_id):
            processes[node_id].terminate()
            processes[node_id].join(timeout=5)
            assert not processes[node_id].is_alive()
            address = listeners[node_id].getsockname()
            listeners[node_id].close()
            return address

        def request_task(url, worker_id):
            with requests.Session() as worker:
                worker.trust_env = False
                response = worker.post(f"{url}/tasks/request", json={"worker_id": worker_id}, timeout=15)
                assert response.status_code == 200, response.text
                return response.json()

        def check_queues(active_nodes, running, length):
            for url in active_nodes.values():
                state = wait_for_status(
                    client, url,
                    lambda state: state["commit_length"] >= length
                    and state["coordinator"]["applied_length"] == state["commit_length"],
                    [processes[node_id] for node_id in active_nodes],
                )
                assert state["coordinator"]["tasks"] == {
                    "PENDING": {"count": 6 - len(running), "tasks": [task_id for task_id in range(6) if task_id not in running]},
                    "RUNNING": {"count": len(running), "tasks": sorted(running)},
                    "COMPLETED": {"count": 0, "tasks": []},
                    "FAILED": {"count": 0, "tasks": []},
                }

        try:
            for node_id in nodes:
                launch(node_id)
            leader = wait_for_leader(client, nodes, list(processes.values()))
            leader_id = leader["node_id"]
            leader_url = nodes[leader_id]
            follower_id = next(node_id for node_id in nodes if node_id != leader_id)
            response = client.post(
                f"{nodes[follower_id]}/tasks/request", json={"worker_id": "worker_1"}, timeout=3,
            )
            assert response.status_code == 503
            assert response.json()["detail"]["leader_url"] == leader_url

            for invalid in ({}, {"worker_id": ""}, {"worker_id": "   "}, {"worker_id": None}, {"worker_id": 1}):
                response = client.post(f"{leader_url}/tasks/request", json=invalid, timeout=3)
                assert response.status_code == 422, response.text
            for command in ({"type": "SYNC_QUEUE"}, {"type": "ASSIGN_TASK", "task_id": 0}):
                response = client.post(f"{leader_url}/raft/broadcast", json={"msg": command}, timeout=3)
                assert response.status_code == 400
            assert request_task(leader_url, "worker_1") == {"task": None, "finished": False, "failed_count": 0}

            job = dict(make_job(), width=201, height=101)
            response = client.post(f"{leader_url}/jobs", json=job, timeout=8)
            assert response.status_code == 200, response.text

            workers = ("worker_1", "worker_1", "worker_2", "worker_3")
            with ThreadPoolExecutor(max_workers=4) as executor:
                results = list(executor.map(lambda worker_id: request_task(leader_url, worker_id), workers))
            assert sorted(result["status"] for result in results[:2]) == ["already_assigned", "assigned"]
            assert results[0]["task"] == results[1]["task"]
            assignments = {worker_id: result["task"]["task_id"] for worker_id, result in zip(workers, results)}
            assert set(assignments.values()) == {0, 1, 2}
            assert all(result["attempt"] == 1 and result["job"] == job for result in results)
            length = client.get(f"{leader_url}/status", timeout=3).json()["commit_length"]
            check_queues(nodes, set(assignments.values()), length)
            print("[TEST] Concurrent HTTP requests produced three distinct assignments on all replicas", flush=True)

            print(f"[TEST] Killing leader {leader_id}; workers will retry their existing assignments", flush=True)
            address = stop(leader_id)
            surviving_nodes = {node_id: url for node_id, url in nodes.items() if node_id != leader_id}
            replacement = wait_for_leader(
                client, surviving_nodes, [processes[node_id] for node_id in surviving_nodes],
                minimum_term=leader["current_term"] + 1,
            )
            replacement_url = nodes[replacement["node_id"]]
            for worker_id, task_id in assignments.items():
                result = request_task(replacement_url, worker_id)
                assert result["status"] == "already_assigned"
                assert result["task"]["task_id"] == task_id
                assert result["attempt"] == 1
            result = request_task(replacement_url, "worker_4")
            assert result["status"] == "assigned"
            assert result["task"]["task_id"] == 3
            assert result["attempt"] == 1
            length = client.get(f"{replacement_url}/status", timeout=3).json()["commit_length"]
            check_queues(surviving_nodes, {0, 1, 2, 3}, length)
            print("[TEST] The replacement returned the same assignments and assigned the next pending task", flush=True)

            listener = stack.enter_context(socket.socket())
            listener.bind(address)
            listener.listen()
            listeners[leader_id] = listener
            launch(leader_id)
            current = wait_for_leader(client, nodes, list(processes.values()), minimum_term=replacement["current_term"])
            check_queues(nodes, {0, 1, 2, 3}, length)
            print("[TEST] The restarted node recovered the assignments and caught up", flush=True)

            current_id = current["node_id"]
            current_url = nodes[current_id]
            before = client.get(f"{current_url}/status", timeout=3).json()
            for node_id in nodes:
                if node_id != current_id:
                    stop(node_id)
            response = client.post(f"{current_url}/tasks/request", json={"worker_id": "worker_1"}, timeout=8)
            assert response.status_code == 503, response.text
            assert "may still commit" in response.json()["detail"]["message"]
            after = client.get(f"{current_url}/status", timeout=3).json()
            assert after["commit_length"] == before["commit_length"]
            assert after["coordinator"] == before["coordinator"]
            print("[TEST] With no majority, even a busy-worker retry returns 503 instead of a stale assignment", flush=True)
        finally:
            for process in processes.values():
                if process.is_alive():
                    process.terminate()
            for process in processes.values():
                process.join(timeout=5)
                assert not process.is_alive()
    print("Raft task assignment passed HTTP validation, concurrency, leader failure, restart and quorum-loss tests!")


if __name__ == "__main__":
    test_assignment_cluster()
