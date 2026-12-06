import json
import socket
import sqlite3
import time
from contextlib import ExitStack, closing
from multiprocessing import Event, Process
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import requests

from protocols.Raft.run import run_node
from renderer.mandelbrot import MandelbrotRenderer
from Tests.test_raft_cluster import wait_for_leader, wait_for_status
from worker.worker import Worker


def run_worker_with_lost_reply(urls, committed, resume):
    original_request = requests.Session.request
    dropped = False

    def request(session, method, url, **kwargs):
        nonlocal dropped
        response = original_request(session, method, url, **kwargs)
        if not dropped and url.endswith("/tasks/complete") and response.status_code == 200 and response.json()["accepted"]:
            dropped = True
            committed.set()
            assert resume.wait(40), "Test did not release the lost completion response"
            raise requests.ReadTimeout("Test discarded the committed completion response")
        return response

    with patch.object(requests.Session, "request", request):
        Worker("reply_lost", urls).run()


def run_worker_until_killed(urls, assigned):
    worker = Worker("killed_worker", urls)
    assert worker.request_task() is not None
    assigned.set()
    time.sleep(60)


def run_worker(urls):
    Worker("survivor", urls).run()


def read_commands(path):
    with closing(sqlite3.connect(path)) as connection:
        logs, length = connection.execute("SELECT logs, commit_length FROM raft_state WHERE id = 1").fetchone()
    return [entry["msg"] for entry in json.loads(logs)[:length]]


def test_worker_recovery_cluster():
    with TemporaryDirectory() as directory, ExitStack() as stack, requests.Session() as client:
        client.trust_env = False
        nodes = {}
        listeners = {}
        processes = {}
        workers = []
        committed, resume, assigned = Event(), Event(), Event()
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
                kwargs={"task_timeout": 15},
            )
            process.start()
            processes[node_id] = process

        def stop(node_id):
            processes[node_id].terminate()
            processes[node_id].join(5)
            assert not processes[node_id].is_alive()
            address = listeners[node_id].getsockname()
            listeners[node_id].close()
            return address

        def start_worker(target, args):
            process = Process(target=target, args=args)
            process.start()
            workers.append(process)
            return process

        try:
            for node_id in nodes:
                launch(node_id)
            leader = wait_for_leader(client, nodes, list(processes.values()))
            leader_id = leader["node_id"]
            leader_url = nodes[leader_id]
            urls = [leader_url] + [url for url in nodes.values() if url != leader_url]
            response = client.post(f"{leader_url}/jobs", json={
                "width": 8, "height": 2, "tile_size": 2, "max_iterations": 10,
            }, timeout=15)
            assert response.status_code == 200, response.text
            job = response.json()["job"]

            lost_reply_worker = start_worker(run_worker_with_lost_reply, (urls, committed, resume))
            assert committed.wait(30), "Worker did not commit its first result"
            print("[TEST] Task 0 committed, but its worker has not received the success response", flush=True)
            doomed_worker = start_worker(run_worker_until_killed, (urls, assigned))
            assert assigned.wait(30), "Worker did not receive its assignment"
            old_assignment = client.post(f"{leader_url}/tasks/request", json={"worker_id": "killed_worker"}, timeout=15).json()
            assert old_assignment["task"]["task_id"] == 1
            old_result = MandelbrotRenderer(job).render_tile(old_assignment["task"])
            payload = {"task_id": 1, "worker_id": "killed_worker", "attempt": 1, "result": old_result}
            follower_url = next(url for url in urls if url != leader_url)
            assert client.post(f"{follower_url}/tasks/complete", json=payload, timeout=15).status_code == 503
            assert client.post(f"{leader_url}/tasks/complete", json=dict(payload, result=[]), timeout=15).status_code == 422
            assert client.post(f"{leader_url}/tasks/complete", json=dict(payload, result=[[True, 1], [1, 1]]), timeout=15).status_code == 422
            assert client.post(f"{leader_url}/tasks/complete", json=dict(payload, task_id=999), timeout=15).status_code == 404

            doomed_worker.terminate()
            doomed_worker.join(5)
            assert not doomed_worker.is_alive()
            address = stop(leader_id)
            print(f"[TEST] Killed worker holding task 1 and leader {leader_id}; releasing the lost response", flush=True)
            resume.set()
            survivor = start_worker(run_worker, (urls,))
            surviving_nodes = {node_id: url for node_id, url in nodes.items() if node_id != leader_id}
            surviving_processes = [processes[node_id] for node_id in surviving_nodes]
            replacement = wait_for_leader(
                client, surviving_nodes, surviving_processes, minimum_term=leader["current_term"] + 1,
            )
            replacement_url = nodes[replacement["node_id"]]
            state = wait_for_status(client, replacement_url, lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 4,
                                    surviving_processes, timeout=45)
            for worker in (lost_reply_worker, survivor):
                worker.join(20)
                assert worker.exitcode == 0, "A surviving worker failed to finish"
            assert state["coordinator"]["tasks"]["FAILED"]["count"] == 0
            rejected = client.post(f"{replacement_url}/tasks/complete", json=payload, timeout=15)
            assert rejected.status_code == 200
            assert rejected.json() == {"accepted": False, "reason": "stale_assignment"}
            status = client.get(f"{replacement_url}/jobs/status", timeout=15).json()
            assert status["finished"] is True
            print("[TEST] Workers found the replacement leader, retried the lost reply, and finished all four tiles", flush=True)

            listener = stack.enter_context(socket.socket())
            listener.bind(address)
            listener.listen()
            listeners[leader_id] = listener
            launch(leader_id)
            current = wait_for_leader(client, nodes, list(processes.values()), minimum_term=replacement["current_term"])
            for node_id, url in nodes.items():
                wait_for_status(client, url, lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 4,
                                list(processes.values()))
                commands = read_commands(Path(directory) / f"{node_id}.sqlite")
                completions = [command for command in commands if command["type"] == "COMPLETE_TASK"]
                assert sorted(command["task_id"] for command in completions) == [0, 1, 2, 3]
                assert next(command for command in completions if command["task_id"] == 1)["attempt"] == 2
                assert next(command for command in completions if command["task_id"] == 0)["attempt"] == 1
                assignments = [command for command in commands if command["type"] == "ASSIGN_TASK" and command["task_id"] == 1]
                assert [command["attempt"] for command in assignments] == [1, 2]
                assert assignments[0]["deadline"] == old_assignment["deadline"]
                assert any(command["type"] == "EXPIRE_TASK" and command["task_id"] == 1 for command in commands)
                for completion in completions:
                    task = next(command for command in commands if command["type"] == "ASSIGN_TASK" and command["task_id"] == completion["task_id"])
                    tile_id = task["task_id"]
                    tile = {"task_id": tile_id, "row_start": 0, "row_end": 2, "col_start": tile_id * 2, "col_end": tile_id * 2 + 2}
                    assert completion["result"] == MandelbrotRenderer(job).render_tile(tile)
            print("[TEST] Restarted leader caught up: every database has the same four accepted results and the expired attempt", flush=True)

            current_id = current["node_id"]
            for node_id in nodes:
                if node_id != current_id:
                    stop(node_id)
            response = client.get(f"{nodes[current_id]}/jobs/status", timeout=15)
            assert response.status_code == 503, response.text
            print("[TEST] An isolated leader refuses to confirm that the job is finished", flush=True)
        finally:
            for process in workers + list(processes.values()):
                if process.is_alive():
                    process.terminate()
            for process in workers + list(processes.values()):
                process.join(5)
                assert not process.is_alive()
    print("Raft rendering recovered from a lost completion reply, worker crash, leader crash and coordinator restart!")


if __name__ == "__main__":
    test_worker_recovery_cluster()
