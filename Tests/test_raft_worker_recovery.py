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

from event_log import log_event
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
        Worker("worker_1", urls).run()


def run_worker_until_killed(urls, assigned):
    worker = Worker("worker_2", urls)
    assert worker.request_task() is not None
    assigned.set()
    time.sleep(60)


def run_worker(urls):
    Worker("worker_3", urls).run()


def read_commands(path):
    with closing(sqlite3.connect(path)) as connection:
        logs, length = connection.execute("SELECT logs, commit_length FROM raft_state WHERE id = 1").fetchone()
    return [entry["msg"] for entry in json.loads(logs)[:length]]


def test_worker_recovery_cluster():
    started = time.monotonic()
    metrics = {}
    log_event("TEST 1/6", "Starting three coordinators with fresh temporary databases")
    log_event("TRACE", "log[N] is a Raft log position, not a task ID. Idle heartbeats and SYNC_QUEUE details stay quiet.")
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
            log_event("TEST 1/6", f"Leader is {leader_id}; submitting a job with four small tiles")
            leader_url = nodes[leader_id]
            urls = [leader_url] + [url for url in nodes.values() if url != leader_url]
            response = client.post(f"{leader_url}/jobs", json={
                "width": 8, "height": 2, "tile_size": 2, "max_iterations": 10,
            }, timeout=15)
            assert response.status_code == 200, response.text
            job = response.json()["job"]

            log_event("TEST 2/6", "Starting worker_1; discarding its first successful completion reply")
            lost_reply_worker = start_worker(run_worker_with_lost_reply, (urls, committed, resume))
            assert committed.wait(30), "Worker did not commit its first result"
            log_event("TEST 2/6", "Task 0 committed, but its worker has not received the success response")
            doomed_worker = start_worker(run_worker_until_killed, (urls, assigned))
            assert assigned.wait(30), "Worker did not receive its assignment"
            old_assignment = client.post(f"{leader_url}/tasks/request", json={"worker_id": "worker_2"}, timeout=15).json()
            assert old_assignment["task"]["task_id"] == 1
            old_result = MandelbrotRenderer(job).render_tile(old_assignment["task"])
            payload = {"task_id": 1, "worker_id": "worker_2", "attempt": 1, "result": old_result}
            follower_url = next(url for url in urls if url != leader_url)
            assert client.post(f"{follower_url}/tasks/complete", json=payload, timeout=15).status_code == 503
            assert client.post(f"{leader_url}/tasks/complete", json=dict(payload, result=[]), timeout=15).status_code == 422
            assert client.post(f"{leader_url}/tasks/complete", json=dict(payload, result=[[True, 1], [1, 1]]), timeout=15).status_code == 422
            assert client.post(f"{leader_url}/tasks/complete", json=dict(payload, task_id=999), timeout=15).status_code == 404

            log_event("TEST 3/6", f"Killing worker_2 holding task 1, then leader {leader_id}; connection failures are expected")
            worker_failed_at = time.monotonic()
            doomed_worker.terminate()
            doomed_worker.join(5)
            assert not doomed_worker.is_alive()
            leader_failed_at = time.monotonic()
            address = stop(leader_id)
            log_event("TEST 3/6", "Releasing the lost reply and starting worker_3; workers must find the replacement leader")
            resume.set()
            survivor = start_worker(run_worker, (urls,))
            surviving_nodes = {node_id: url for node_id, url in nodes.items() if node_id != leader_id}
            surviving_processes = [processes[node_id] for node_id in surviving_nodes]
            replacement = wait_for_leader(
                client, surviving_nodes, surviving_processes, minimum_term=leader["current_term"] + 1,
            )
            metrics["Leader kill -> replacement observed"] = time.monotonic() - leader_failed_at
            log_event("TEST 3/6", f"Replacement is {replacement['node_id']} in term {replacement['current_term']}")
            replacement_url = nodes[replacement["node_id"]]
            wait_for_status(client, replacement_url,
                            lambda state: 1 in state["coordinator"]["tasks"]["COMPLETED"]["tasks"],
                            surviving_processes, timeout=45)
            metrics["Worker kill -> task 1 completed"] = time.monotonic() - worker_failed_at
            state = wait_for_status(client, replacement_url, lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 4,
                                    surviving_processes, timeout=45)
            metrics["Worker kill -> all tiles completed"] = time.monotonic() - worker_failed_at
            for worker in (lost_reply_worker, survivor):
                worker.join(20)
                assert worker.exitcode == 0, "A surviving worker failed to finish"
            assert state["coordinator"]["tasks"]["FAILED"]["count"] == 0
            rejected = client.post(f"{replacement_url}/tasks/complete", json=payload, timeout=15)
            assert rejected.status_code == 200
            assert rejected.json() == {"accepted": False, "reason": "stale_assignment"}
            status = client.get(f"{replacement_url}/jobs/status", timeout=15).json()
            assert status["finished"] is True
            log_event("TEST 3/6", "All four tiles completed; obsolete attempt rejected; surviving workers stopped normally")

            log_event("TEST 4/6", f"Restarting {leader_id} from its existing SQLite database")
            restarted_at = time.monotonic()
            listener = stack.enter_context(socket.socket())
            listener.bind(address)
            listener.listen()
            listeners[leader_id] = listener
            launch(leader_id)
            wait_for_status(client, nodes[leader_id],
                            lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 4,
                            list(processes.values()))
            metrics["Restart -> restored results observed"] = time.monotonic() - restarted_at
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
            retries = sum(command["type"] == "ASSIGN_TASK" and command["attempt"] > 1 for command in commands)
            completed_count = state["coordinator"]["tasks"]["COMPLETED"]["count"]
            failed_count = state["coordinator"]["tasks"]["FAILED"]["count"]
            log_event("TEST 4/6", "All three databases verified: four correct results, task 0 once, task 1 retried as attempt 2")

            current_id = current["node_id"]
            log_event("TEST 5/6", f"Stopping BOTH followers of {current_id}; testing loss of majority, not a network partition")
            for node_id in nodes:
                if node_id != current_id:
                    stop(node_id)
            response = client.get(f"{nodes[current_id]}/jobs/status", timeout=15)
            assert response.status_code == 503, response.text
            log_event("TEST 5/6", "PASS: isolated leader returned HTTP 503; it cannot confirm success without a majority")
        finally:
            log_event("TEST 6/6", "Stopping test processes and cleaning up temporary databases")
            for process in workers + list(processes.values()):
                if process.is_alive():
                    process.terminate()
            for process in workers + list(processes.values()):
                process.join(5)
                assert not process.is_alive()
    rows = [(name, f"{seconds:.2f} s") for name, seconds in metrics.items()]
    rows.extend([
        ("Task reassignments (committed)", str(retries)),
        ("Completed / failed tasks", f"{completed_count} / {failed_count}"),
        ("Duplicate committed completions", "0 (checked on all replicas)"),
        ("Loss of majority", "PASS: HTTP 503"),
        ("Total test time (including cleanup)", f"{time.monotonic() - started:.2f} s"),
    ])
    print("\nRECOVERY TEST: PASS", flush=True)
    print("Times are observed through polling; task recovery includes the remaining lease (15s when assigned).", flush=True)
    print("This four-tile correctness test is not a rendering performance benchmark.\n", flush=True)
    print(f"{'Measurement':<44} | Result", flush=True)
    print("-" * 76, flush=True)
    for name, result in rows:
        print(f"{name:<44} | {result}", flush=True)


if __name__ == "__main__":
    test_worker_recovery_cluster()
