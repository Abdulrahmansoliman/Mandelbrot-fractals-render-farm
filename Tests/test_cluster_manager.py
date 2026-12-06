import socket
import threading
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import requests
import uvicorn

from cluster.manager import ClusterManager
from cluster.server import create_app
from Tests.test_raft_cluster import wait_for_leader, wait_for_status


job = {
    "width": 4, "height": 4, "tile_size": 2,
    "real_min": -2, "real_max": 1,
    "imag_min": -1, "imag_max": 1, "max_iterations": 10,
}


def free_addresses(count):
    nodes = {}
    with ExitStack() as stack:
        for index in range(count):
            listener = stack.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            nodes[f"node_{index + 1}"] = f"http://127.0.0.1:{listener.getsockname()[1]}"
    return nodes


@contextmanager
def running_controls(manager):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        url = f"http://127.0.0.1:{listener.getsockname()[1]}"
        server = uvicorn.Server(uvicorn.Config(create_app(manager), log_level="error"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 40
            while not server.started and time.monotonic() < deadline:
                assert thread.is_alive(), "Control server stopped during startup"
                time.sleep(0.05)
            assert server.started, "Control server did not start"
            yield url
        finally:
            server.should_exit = True
            thread.join(timeout=20)
            assert not thread.is_alive(), "Control server did not stop"
            assert not manager.running
            assert all(not process.is_alive() for process in manager.node_processes.values())
            assert all(not process.is_alive() for process in manager.worker_manager.workers.values())


def post_control(client, url, path, expected=200):
    response = client.post(f"{url}{path}", timeout=20)
    assert response.status_code == expected, response.text
    return response.json()


def test_raft_controls():
    with TemporaryDirectory() as directory, requests.Session() as client:
        client.trust_env = False
        nodes = free_addresses(3)
        manager = ClusterManager(nodes, directory, worker_count=2, task_timeout=60)
        with running_controls(manager) as controls:
            status = client.get(f"{controls}/cluster/status", timeout=3).json()
            assert all(node["alive"] for node in status["nodes"].values())
            assert all(worker["alive"] for worker in status["workers"].values())
            assert status["mode"] == "raft"
            original_pids = {node_id: node["pid"] for node_id, node in status["nodes"].items()}
            post_control(client, controls, "/nodes/unknown/kill", 404)
            post_control(client, controls, "/workers/unknown/restart", 404)
            assert not post_control(client, controls, "/nodes/node_1/restart")["restarted"]
            assert not post_control(client, controls, "/workers/worker_1/restart")["restarted"]

            for worker_id in status["workers"]:
                assert post_control(client, controls, f"/workers/{worker_id}/kill")["killed"]
            assert not post_control(client, controls, "/workers/worker_1/kill")["killed"]

            leader = wait_for_leader(client, nodes, list(manager.node_processes.values()))
            leader_id = leader["node_id"]
            response = client.post(f"{nodes[leader_id]}/jobs", json=job, timeout=10)
            assert response.status_code == 200, response.text
            for url in nodes.values():
                wait_for_status(client, url, lambda state: state["coordinator"]["job"] == job,
                                list(manager.node_processes.values()))

            assert post_control(client, controls, f"/nodes/{leader_id}/kill")["killed"]
            assert not post_control(client, controls, f"/nodes/{leader_id}/kill")["killed"]
            status = client.get(f"{controls}/cluster/status", timeout=3).json()
            assert not status["nodes"][leader_id]["alive"]
            surviving_nodes = {}
            surviving_processes = []
            for node_id, node in status["nodes"].items():
                if node_id != leader_id:
                    assert node["alive"] and node["pid"] == original_pids[node_id]
                    surviving_nodes[node_id] = nodes[node_id]
                    surviving_processes.append(manager.node_processes[node_id])
            replacement = wait_for_leader(client, surviving_nodes, surviving_processes,
                                          minimum_term=leader["current_term"] + 1)
            assert replacement["coordinator"]["tasks"]["PENDING"]["count"] == 4

            assert post_control(client, controls, f"/nodes/{leader_id}/restart")["restarted"]
            assert manager.node_processes[leader_id].pid != original_pids[leader_id]
            restored = wait_for_status(client, nodes[leader_id],
                                       lambda state: state["current_leader"] == replacement["node_id"],
                                       list(manager.node_processes.values()))
            assert restored["coordinator"]["job"] == job
            assert restored["coordinator"]["tasks"]["PENDING"]["count"] == 4
            assert (Path(directory) / f"{leader_id}.sqlite").exists()

            follower = manager.node_processes[leader_id]
            follower.terminate()
            follower.join(timeout=5)
            status = client.get(f"{controls}/cluster/status", timeout=3).json()
            assert not status["nodes"][leader_id]["alive"]
            port = urlsplit(nodes[leader_id]).port
            with socket.socket() as occupied:
                occupied.bind(("127.0.0.1", port))
                occupied.listen()
                post_control(client, controls, f"/nodes/{leader_id}/restart", 503)
                assert occupied.getsockname()[1] == port
                assert all(process.is_alive() for process in surviving_processes)
            assert post_control(client, controls, f"/nodes/{leader_id}/restart")["restarted"]

            for worker_id in status["workers"]:
                assert post_control(client, controls, f"/workers/{worker_id}/restart")["restarted"]
            for url in nodes.values():
                finished = wait_for_status(client, url,
                                           lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 4,
                                           list(manager.node_processes.values()))
                assert finished["coordinator"]["tasks"]["FAILED"]["count"] == 0

            for node_id in nodes:
                assert post_control(client, controls, f"/nodes/{node_id}/kill")["killed"]
            status = client.get(f"{controls}/cluster/status", timeout=3).json()
            assert all(not node["alive"] for node in status["nodes"].values())
            assert post_control(client, controls, f"/nodes/{leader_id}/restart")["restarted"]
        for url in nodes.values():
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", urlsplit(url).port))
    print("Raft controls kept surviving nodes running, restored saved jobs, and restarted workers to finish rendering!")


def test_single_controls():
    with TemporaryDirectory() as directory, requests.Session() as client:
        client.trust_env = False
        nodes = free_addresses(1)
        manager = ClusterManager(nodes, directory, worker_count=1, mode="single", job=job)
        with running_controls(manager) as controls:
            wait_for_status(client, nodes["node_1"], lambda state: state["COMPLETED"]["count"] == 4,
                            list(manager.node_processes.values()))
            post_control(client, controls, "/workers/worker_1/kill")
            original_pid = manager.node_processes["node_1"].pid
            assert post_control(client, controls, "/nodes/node_1/kill")["killed"]
            assert post_control(client, controls, "/nodes/node_1/restart")["restarted"]
            assert manager.node_processes["node_1"].pid != original_pid
            status = client.get(f"{nodes['node_1']}/status", timeout=3).json()
            assert status["PENDING"]["count"] == 4
            assert post_control(client, controls, "/workers/worker_1/restart")["restarted"]
            wait_for_status(client, nodes["node_1"], lambda state: state["COMPLETED"]["count"] == 4,
                            list(manager.node_processes.values()))
    print("Single mode starts and restarts through the same controls; its queue resets on coordinator restart.")


def test_startup_failure():
    with TemporaryDirectory() as directory, socket.socket() as occupied:
        nodes = free_addresses(1)
        occupied.bind(("127.0.0.1", 0))
        occupied.listen()
        nodes["node_2"] = f"http://127.0.0.1:{occupied.getsockname()[1]}"
        manager = ClusterManager(nodes, directory, worker_count=1)
        try:
            try:
                manager.start()
            except OSError:
                pass
            else:
                raise AssertionError("Startup should fail when a node port is occupied")
            assert not manager.running
            assert len(manager.node_processes) == 1
            assert not manager.node_processes["node_1"].is_alive()
            assert not manager.worker_manager.workers
            assert occupied.fileno() != -1
        finally:
            manager.stop()
    print("Partial startup failure stopped only the processes owned by the launcher.")


if __name__ == "__main__":
    test_raft_controls()
    test_single_controls()
    test_startup_failure()
