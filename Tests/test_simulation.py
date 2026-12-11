import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
import uvicorn

from cluster.manager import ClusterManager
from cluster.server import create_app
from cluster.simulation import SimulationManager
from Tests.test_cluster_manager import free_addresses
from Tests.test_dashboard_http import wait_for_dashboard


@contextmanager
def dashboard(manager):
    app = create_app(manager, auto_start=False)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        url = f"http://127.0.0.1:{listener.getsockname()[1]}"
        server = uvicorn.Server(uvicorn.Config(app, log_level="error"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 10
            while not server.started and time.monotonic() < deadline:
                time.sleep(0.05)
            assert server.started
            yield url, app.state.simulation
        finally:
            server.should_exit = True
            thread.join(timeout=20)
            assert not thread.is_alive()


def test_simulation():
    with TemporaryDirectory() as temporary, requests.Session() as client:
        client.trust_env = False
        directory = Path(temporary) / "raft"
        manager = ClusterManager(free_addresses(3), directory, worker_count=3)
        with dashboard(manager) as (url, simulation):
            info = client.get(url + "/simulation", timeout=3).json()
            assert info["phase"] == "stopped"
            assert manager.node_processes == {}
            initial_nodes = client.get(url + "/dashboard/state", timeout=3).json()["nodes"]
            assert len(initial_nodes) == 3
            assert all(node["startup_state"] == "not_started" for node in initial_nodes)
            payload = {"run_id": info["run_id"], "worker_count": 7, "task_timeout": 30,
                       "job": {"width": 20, "height": 16, "tile_size": 8, "max_iterations": 10}}
            assert client.post(url + "/simulation/new", json={**payload, "worker_count": 0}, timeout=3).status_code == 422
            assert client.get(url + "/simulation", timeout=3).json()["run_id"] == info["run_id"]

            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(client.post, url + "/simulation/new", json=payload, timeout=120)
                phases = set()
                with requests.Session() as monitor:
                    monitor.trust_env = False
                    while not future.done():
                        phases.add(monitor.get(url + "/simulation", timeout=3).json()["phase"])
                        time.sleep(0.1)
                response = future.result()
            assert response.status_code == 200, response.text
            assert phases & {"starting", "electing", "creating_job"}, phases
            info = response.json()
            assert info["settings"]["worker_count"] == 7
            first = simulation.manager
            first_simulation_id = info["simulation_id"]
            first_directory = first.database_dir
            assert len(first.worker_manager.workers) == 7
            state = wait_for_dashboard(client, url, lambda state: state["preview"] and state["preview"]["counts"]["COMPLETED"] == 6)
            assert len(state["workers"]) == 7
            assert client.get(url + "/dashboard/image", timeout=20).status_code == 200
            assert client.post(url + "/simulation/new", json=payload, timeout=3).status_code == 409

            response = client.post(url + "/simulation/stop", json={"run_id": info["run_id"]}, timeout=20)
            assert response.json()["phase"] == "stopped"
            assert all(not process.is_alive() for process in first.node_processes.values())
            assert all(not process.is_alive() for process in first.worker_manager.workers.values())
            recorded = client.get(f"{url}/dashboard/summary/{first_simulation_id}", timeout=10).json()
            assert recorded["benchmarks"] == [], "A normal simulation must not need a comparison"
            assert recorded["timeline"]["accepted_completions"] == 6, recorded
            assert recorded["timeline"]["samples"]
            assert any(marker["kind"] == "leader" for marker in recorded["timeline"]["markers"])
            assert client.get(url, timeout=3).status_code == 200
            assert len(list(first_directory.glob("*.sqlite"))) == 3

            response = client.post(url + "/simulation/restart", json={"run_id": info["run_id"]}, timeout=120)
            assert response.status_code == 200, response.text
            info = response.json()
            assert simulation.manager.database_dir == first_directory
            assert info["simulation_id"] == first_simulation_id
            history = client.get(f"{url}/dashboard/history/{first_simulation_id}/events", timeout=10).json()
            assert len(history["simulation"]["sessions"]) == 2
            assert history["total"] > 0
            wait_for_dashboard(client, url, lambda state: state["preview"] and state["preview"]["counts"]["COMPLETED"] == 6)

            response = client.post(url + "/simulation/new", json={**payload, "run_id": info["run_id"], "worker_count": 2,
                                                                 "job": {"width": 8, "height": 8, "tile_size": 8}}, timeout=120)
            assert response.status_code == 200, response.text
            assert simulation.manager.database_dir != first_directory
            assert response.json()["simulation_id"] != first_simulation_id
            assert len(client.get(url + "/dashboard/history", timeout=10).json()["simulations"]) == 2
            assert len(list(first_directory.glob("*.sqlite"))) == 3
            state = wait_for_dashboard(client, url, lambda state: state["preview"] and state["preview"]["counts"]["COMPLETED"] == 1)
            assert len(state["workers"]) == 2
            second_directory = simulation.manager.database_dir

        restored = SimulationManager(ClusterManager(manager.nodes, directory))
        try:
            assert restored.phase == "stopped"
            assert restored.manager.database_dir == second_directory
            assert restored.settings.worker_count == 2
            assert restored.settings.job.width == 8
            assert restored.manager.simulation_id == simulation.manager.simulation_id
        finally:
            restored.stop()
    print("Simulation controls passed: idle startup, seven workers, live startup status, stop, saved restart, new isolated job, validation, and restored settings.")


if __name__ == "__main__":
    test_simulation()
