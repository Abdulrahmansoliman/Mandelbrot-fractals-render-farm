import time
from pathlib import Path
from tempfile import TemporaryDirectory

import requests

from cluster.manager import ClusterManager
from Tests.test_cluster_manager import free_addresses
from Tests.test_dashboard_http import wait_for_dashboard
from Tests.test_simulation import dashboard


def wait_for_plan(client, url, phase, timeout=40):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        info = client.get(url + "/simulation", timeout=3).json()
        if info["chaos"]["phase"] == phase:
            return info
        time.sleep(0.1)
    raise AssertionError(f"Plan did not reach {phase}: {info['chaos']}")


def test_chaos_http():
    with TemporaryDirectory() as temporary, requests.Session() as client:
        client.trust_env = False
        manager = ClusterManager(free_addresses(3), Path(temporary) / "raft", worker_count=2)
        with dashboard(manager) as (url, simulation):
            info = client.get(url + "/simulation", timeout=3).json()
            payload = {"run_id": info["run_id"], "worker_count": 2,
                       "job": {"width": 32, "height": 32, "tile_size": 8, "max_iterations": 20}}
            bad = {"after_seconds": 0, "action": "kill_worker", "source": "worker_3"}
            response = client.post(url + "/simulation/new", json={**payload, "chaos_plan": [bad]}, timeout=3)
            assert response.status_code == 409, response.text
            assert simulation.manager is manager and not manager.node_processes
            plan = [
                {"after_seconds": 0, "action": "kill_leader"},
                {"after_seconds": 1, "action": "restart_killed_leader"},
                {"after_seconds": 3, "action": "configure_link", "source": "worker_1", "target": "all", "response_loss_percent": 100},
                {"after_seconds": 4, "action": "partition_all"},
                {"after_seconds": 6, "action": "restore_network"},
            ]
            response = client.post(url + "/simulation/new", json={**payload, "chaos_plan": plan}, timeout=120)
            assert response.status_code == 200, response.text
            info = wait_for_plan(client, url, "finished")
            assert all(step["status"] == "completed" for step in info["chaos"]["steps"]), info["chaos"]
            assert not simulation.manager.network.get_status()["active"]
            state = wait_for_dashboard(client, url, lambda state: state["preview"] and state["preview"]["counts"]["COMPLETED"] == 16, timeout=60)
            assert all(node["alive"] for node in state["nodes"])
            assert client.get(url + "/dashboard/image", timeout=20).status_code == 200
            events = simulation.manager.get_events(0, 500)["events"]
            assert any(event["event_type"] == "chaos.finished" for event in events)
            assert sum(event["event_type"] == "chaos.action_scheduled" for event in events) == 5

            pending = [{"after_seconds": 300, "action": "kill_leader"}]
            response = client.post(url + "/simulation/new", json={**payload, "run_id": info["run_id"], "chaos_plan": pending}, timeout=120)
            assert response.status_code == 200, response.text
            info = response.json()
            runner = simulation.chaos
            assert client.post(url + "/simulation/chaos/cancel", json={"run_id": "old"}, timeout=3).status_code == 409
            response = client.post(url + "/simulation/chaos/cancel", json={"run_id": info["run_id"]}, timeout=3)
            assert response.json()["chaos"]["phase"] == "cancelled", response.text
            runner.thread.join(2)
            assert not runner.thread.is_alive()
            assert all(process.is_alive() for process in simulation.manager.node_processes.values())
            response = client.post(url + "/simulation/restart", json={"run_id": info["run_id"]}, timeout=120)
            assert response.status_code == 200, response.text
            assert response.json()["chaos"]["phase"] == "idle"
            assert response.json()["settings"]["chaos_plan"][0]["after_seconds"] == 300
    print("Scheduled chaos passed: real leader crash/restart, worker reply loss, total partition, restore, rendering, cancellation, and saved restart without replay.")


if __name__ == "__main__":
    test_chaos_http()
