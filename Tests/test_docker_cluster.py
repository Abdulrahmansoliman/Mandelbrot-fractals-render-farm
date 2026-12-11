import json
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
from PIL import Image

from cluster.docker_manager import DockerClusterManager
from Tests.test_cluster_manager import free_addresses
from Tests.test_dashboard_http import wait_for_dashboard
from Tests.test_raft_cluster import wait_for_leader
from Tests.test_simulation import dashboard
from Tests.test_benchmark_http import await_comparison
from Tests.docker_helpers import temporary_volumes


def test_docker_cluster():
    with TemporaryDirectory() as temporary, temporary_volumes(temporary), requests.Session() as client:
        client.trust_env = False
        client.headers["Connection"] = "close"
        initial = DockerClusterManager(free_addresses(3), Path(temporary), worker_count=2)
        with dashboard(initial) as (url, simulation):
            def post(path, payload=None, expected=200):
                response = client.post(url + path, json=payload, timeout=180)
                assert response.status_code == expected, response.text
                return response.json()

            print("[DOCKER] Starting three coordinator containers and two local workers", flush=True)
            info = post("/simulation/new", {
                "run_id": initial.run_id, "worker_count": 2, "task_timeout": 30,
                "job": {"width": 32, "height": 32, "tile_size": 8, "max_iterations": 30},
            })
            assert info["execution"] == "docker"
            manager = simulation.manager
            processes = list(manager.node_processes.values())
            state = wait_for_dashboard(client, url, lambda state: state["preview"] and state["preview"]["counts"]["COMPLETED"] == 16,
                                       timeout=90)
            image = client.get(url + "/dashboard/image", timeout=30)
            assert image.status_code == 200, image.text
            assert Image.open(BytesIO(image.content)).size == (32, 32)
            leader = wait_for_leader(client, manager.nodes, processes)
            old_leader = leader["node_id"]
            audit = client.get(manager.nodes[old_leader] + "/dashboard/audit", timeout=5).json()
            assert len(audit["results"]) == 16
            for node_id, process in manager.node_processes.items():
                details = json.loads(manager.docker.run("inspect", process.container_id))[0]
                mounts = {mount["Destination"]: mount for mount in details["Mounts"]}
                assert mounts["/data"]["Type"] == "volume"
                volumes = json.loads((manager.database_dir / "docker-volumes.json").read_text())
                assert mounts["/data"]["Name"] == volumes[node_id]
                assert details["HostConfig"]["Memory"] == 512 * 1024 * 1024
                assert details["HostConfig"]["NanoCpus"] == 1000000000

            print("[DOCKER] Killing the leader; verifying recovery and a duplicate completion", flush=True)
            old_container = manager.node_processes[old_leader].container_id
            post(f"/nodes/{old_leader}/kill")
            survivors = {node: address for node, address in manager.nodes.items() if node != old_leader}
            replacement = wait_for_leader(client, survivors, [manager.node_processes[node] for node in survivors],
                                          minimum_term=leader["current_term"] + 1)
            selection = {"run_id": manager.run_id, "job_id": state["preview"]["job_id"], "attempt": 1}
            duplicate = post("/dashboard/tasks/0/resend-completion", selection)
            assert duplicate["accepted"] and duplicate["task_unchanged"]
            post(f"/nodes/{old_leader}/restart")
            assert manager.node_processes[old_leader].container_id != old_container
            wait_for_dashboard(client, url, lambda current: all(
                node["state"] and node["state"]["counts"]["COMPLETED"] == 16 for node in current["nodes"]), timeout=45)
            for address in manager.nodes.values():
                assert client.get(address + "/dashboard/audit", timeout=5).json()["results"] == audit["results"]

            print("[DOCKER] Partitioning all coordinators; no success until healing", flush=True)
            post("/network/partition-all", {"run_id": manager.run_id})
            response = client.get(manager.nodes[replacement["node_id"]] + "/jobs/status", timeout=15)
            assert response.status_code == 503, response.text
            post("/network/restore", {"run_id": manager.run_id})
            wait_for_leader(client, manager.nodes, list(manager.node_processes.values()))
            post("/dashboard/tasks/0/resend-completion", selection)

            print("[DOCKER] Pausing and resuming containers through the dashboard", flush=True)
            post("/simulation/pause", {"run_id": manager.run_id})
            assert all(process.state(fresh=True)["Paused"] for process in manager.node_processes.values())
            assert client.get(url + "/dashboard/state", timeout=5).json()["snapshot_paused"]
            post("/simulation/resume", {"run_id": manager.run_id})
            assert all(not process.state(fresh=True)["Paused"] for process in manager.node_processes.values())
            post("/simulation/pause", {"run_id": manager.run_id})
            post("/simulation/stop", {"run_id": manager.run_id})
            assert manager.containers == [] and not manager.network_created
            assert (manager.database_dir / "docker-volumes.json").exists()

            print("[DOCKER] Restarting saved work in new containers", flush=True)
            restarted = post("/simulation/restart", {"run_id": manager.run_id})
            assert restarted["execution"] == "docker"
            assert isinstance(simulation.manager, DockerClusterManager)
            wait_for_dashboard(client, url, lambda current: current["preview"] and current["preview"]["counts"]["COMPLETED"] == 16,
                               timeout=60)
            image_after = client.get(url + "/dashboard/image", timeout=30)
            assert image_after.status_code == 200, image_after.text
            assert image_after.content == image.content
            for address in simulation.manager.nodes.values():
                assert client.get(address + "/dashboard/audit", timeout=5).json()["results"] == audit["results"]
            events = list(simulation.manager.event_dir.glob("*.jsonl"))
            assert events, "Container events must be available to the host history reader"
            post("/simulation/stop", {"run_id": restarted["run_id"]})
        print("Docker integration passed: isolated storage, rendering, leader recovery, duplicate handling, partition healing, pause and saved restart.")


def test_docker_comparison():
    with TemporaryDirectory() as temporary, temporary_volumes(temporary), requests.Session() as client:
        client.trust_env = False
        client.headers["Connection"] = "close"
        manager = DockerClusterManager(free_addresses(3), Path(temporary), worker_count=1)
        with dashboard(manager) as (url, simulation):
            print("[DOCKER] Comparing single and Raft with container coordinators", flush=True)
            response = client.post(url + "/benchmarks", json={
                "run_id": manager.run_id, "worker_count": 1, "task_timeout": 30,
                "job": {"width": 8, "height": 8, "tile_size": 8, "max_iterations": 20},
                "timeout_seconds": 90,
            }, timeout=10)
            assert response.status_code == 202, response.text
            result = await_comparison(client, url, response.json()["benchmark_id"], timeout=240)
            assert result["status"] == "finished", result
            assert {run["mode"] for run in result["runs"]} == {"single", "raft"}
            for run in result["runs"]:
                assert run["execution"] == "docker", run
                assert run["status"] == "completed", run
                assert run["completed_tiles"] == 1 and run["missing_results"] == 0, run
    print("Docker comparison passed: single and Raft both rendered using container coordinators.")


if __name__ == "__main__":
    test_docker_cluster()
    test_docker_comparison()
