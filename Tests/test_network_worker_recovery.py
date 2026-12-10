import time
from io import BytesIO
from multiprocessing import Event, Process
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
from PIL import Image

from events import EventRecorder
from protocols.Raft.storage import RaftStorage
from renderer.image_assembler import ImageAssembler
from renderer.mandelbrot import MandelbrotRenderer
from cluster.manager import ClusterManager
from Tests.test_cluster_manager import free_addresses, job, running_controls
from Tests.test_dashboard_http import wait_for_dashboard
from Tests.test_raft_cluster import wait_for_leader, wait_for_status
from worker.worker import Worker


def submit_with_lost_replies(nodes, assignment, network_path, event_dir, run_id, confirmed):
    events = EventRecorder("worker_1", directory=event_dir, run_id=run_id)
    try:
        worker = Worker("worker_1", list(nodes.values()), events=events,
                        network_path=network_path, coordinator_nodes=nodes)
        worker.assigned_task = assignment["task"]
        worker.attempt = assignment["attempt"]
        pixels = MandelbrotRenderer(assignment["job"]).render_tile(assignment["task"])
        assert worker.submit_result(pixels)
        confirmed.set()
    finally:
        events.close()


def test_network_worker_recovery():
    with TemporaryDirectory() as directory, requests.Session() as client:
        client.trust_env = False
        manager = ClusterManager(free_addresses(3), Path(directory) / "raft", worker_count=2, task_timeout=15)
        with running_controls(manager) as controls:
            manager.kill_worker("worker_1")
            manager.kill_worker("worker_2")
            nodes = manager.nodes
            processes = list(manager.node_processes.values())
            pids = [process.pid for process in processes]
            leader = wait_for_leader(client, nodes, processes)
            leader_url = nodes[leader["node_id"]]
            run = {"run_id": manager.run_id}

            def post(url, path, payload, expected=200):
                response = client.post(url + path, json=payload, timeout=20)
                assert response.status_code == expected, response.text
                return response.json()

            def configure(source, target="all", **settings):
                return post(controls, "/network/configure", {**run, "source": source, "target": target, **settings})

            post(controls, "/network/configure", {"run_id": "old", "source": "worker_1", "target": "all"}, 409)
            for extra in ({"delay_ms": -1}, {"response_loss_percent": 101}, {"source": "unknown"}):
                post(controls, "/network/configure", {**run, "source": "worker_1", "target": "all", **extra}, 422)
            post(leader_url, "/jobs", job)
            assignment = post(leader_url, "/tasks/request", {"worker_id": "worker_1"})
            configure("worker_1", response_loss_percent=100)
            confirmed = Event()
            submitter = Process(target=submit_with_lost_replies,
                                args=(nodes, assignment, manager.network.path, manager.event_dir, manager.run_id, confirmed))
            submitter.start()
            try:
                wait_for_dashboard(client, controls, lambda state: state["preview"]["counts"]["COMPLETED"] == 1)
                assert submitter.is_alive() and not confirmed.is_set()
                print("[TEST 1/4] Completion is committed while every worker HTTP reply is lost. Worker keeps its result.", flush=True)
                restored = post(controls, "/network/restore", run)
                assert not restored["active"] and not restored["link_faults"]
                assert confirmed.wait(15)
                submitter.join(5)
                assert submitter.exitcode == 0
            finally:
                if submitter.is_alive():
                    submitter.terminate()
                submitter.join(5)

            assignment = post(leader_url, "/tasks/request", {"worker_id": "worker_1"})
            configure("worker_1", blocked=True)
            manager.restart_worker("worker_1")
            for url in nodes.values():
                post(url, "/tasks/request", {"worker_id": "worker_1"}, 503)
                assert client.get(url + "/health", timeout=3).status_code == 200
            task_id = assignment["task"]["task_id"]
            wait_for_dashboard(client, controls, lambda state: any(task["task_id"] == task_id and task["status"] == "PENDING"
                                                                  for task in state["preview"]["tasks"]))
            assert manager.worker_manager.workers["worker_1"].is_alive()
            print("[TEST 2/4] A live disconnected worker's assignment expired through Raft. Monitoring remained available.", flush=True)

            for node in nodes:
                configure(node, delay_ms=25, request_loss_percent=10, response_loss_percent=10)
            configure("worker_2", delay_ms=25, request_loss_percent=10, response_loss_percent=10)
            manager.restart_worker("worker_2")
            state = wait_for_dashboard(client, controls, lambda state: state["preview"]["counts"]["COMPLETED"] == 4,
                                       timeout=60)
            assert state["preview"]["counts"]["FAILED"] == 0
            print("[TEST 3/4] Another worker completed every tile under real delays and random request/response loss.", flush=True)
            post(controls, "/network/restore", run)
            current = wait_for_leader(client, nodes, processes)
            url = nodes[current["node_id"]]
            old_result = {"worker_id": "worker_1", "task_id": task_id, "attempt": assignment["attempt"],
                          "result": MandelbrotRenderer(job).render_tile(assignment["task"])}
            assert post(url, "/tasks/complete", old_result) == {"accepted": False, "reason": "stale_assignment"}
            for process in manager.worker_manager.workers.values():
                process.join(20)
                assert process.exitcode == 0

            def stored(node_id):
                storage = RaftStorage(manager.database_dir / f"{node_id}.sqlite")
                try:
                    return storage.load_state()
                finally:
                    storage.close()

            saved = stored(current["node_id"])
            for address in nodes.values():
                wait_for_status(client, address, lambda item: item["commit_length"] >= saved[3], processes)
            for node_id in nodes:
                replica = stored(node_id)
                assert replica[2][:saved[3]] == saved[2][:saved[3]]
                completed = [entry["msg"]["task_id"] for entry in replica[2][:saved[3]]
                             if entry["msg"].get("type") == "COMPLETE_TASK"]
                assert sorted(completed) == [0, 1, 2, 3]
            response = client.get(url + "/jobs/image", timeout=15)
            response.raise_for_status()
            whole = {"task": {"row_start": 0, "row_end": job["height"], "col_start": 0, "col_end": job["width"]}}
            whole["result"] = MandelbrotRenderer(job).render_tile(whole["task"])
            with Image.open(BytesIO(response.content)) as image:
                assert image.tobytes() == ImageAssembler(job).assemble([whole]).tobytes()
            assert all(process.is_alive() for process in processes)
            assert [process.pid for process in processes] == pids
            print("[TEST 4/4] Restore cleared all faults. Stale results rejected, one completion per tile, logs and final PNG agree.", flush=True)
        cursor, kinds = 0, set()
        while True:
            page = manager.event_reader.read(cursor, 500)
            kinds.update(event["event_type"] for event in page["events"])
            cursor = page["next_cursor"]
            if not page["has_more"]:
                break
        assert {"network.message_delayed", "network.message_dropped", "network.message_blocked", "network.rules_changed"} <= kinds


if __name__ == "__main__":
    test_network_worker_recovery()
