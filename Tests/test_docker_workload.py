import json
import time
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
from PIL import Image

from cluster.docker_manager import DockerClusterManager
from Tests.docker_helpers import temporary_volumes
from Tests.test_cluster_manager import free_addresses
from Tests.test_dashboard_http import wait_for_dashboard
from Tests.test_simulation import dashboard


CHAOS = [
    {"after_seconds": 5, "action": "kill_worker", "source": "worker_1"},
    {"after_seconds": 12, "action": "restart_worker", "source": "worker_1"},
    {"after_seconds": 18, "action": "isolate_leader"},
    {"after_seconds": 30, "action": "restore_network"},
]


def run_workload(chaos):
    with TemporaryDirectory() as directory, temporary_volumes(directory), requests.Session() as client:
        client.trust_env = False
        initial = DockerClusterManager(free_addresses(3), Path(directory), worker_count=3)
        with dashboard(initial) as (url, simulation):
            response = client.post(url + "/simulation/new", json={
                "run_id": initial.run_id, "worker_count": 3, "task_timeout": 30,
                "job": {"width": 800, "height": 600, "tile_size": 100, "max_iterations": 100,
                        "real_min": -2, "real_max": 1, "imag_min": -1.125, "imag_max": 1.125},
                "chaos_plan": CHAOS if chaos else [],
            }, timeout=180)
            assert response.status_code == 200, response.text
            started = time.monotonic()
            manager = simulation.manager
            state = wait_for_dashboard(client, url, lambda s: s.get("preview") and
                                       s["preview"]["counts"]["COMPLETED"] == 48, timeout=180)
            elapsed = time.monotonic() - started
            assert state["preview"]["counts"]["FAILED"] == 0
            if chaos:
                deadline = started + 180
                while True:
                    plan = client.get(url + "/simulation", timeout=10).json()["chaos"]
                    if plan["phase"] == "finished":
                        assert all(step["status"] == "completed" for step in plan["steps"]), plan
                        break
                    assert time.monotonic() < deadline, plan
                    time.sleep(0.5)
            wait_for_dashboard(client, url, lambda s: all(n.get("state") and
                               n["state"]["counts"]["COMPLETED"] == 48 for n in s["nodes"]), timeout=45)
            audits = [client.get(address + "/dashboard/audit", timeout=10).json() for address in manager.nodes.values()]
            assert all(audit["results"] == audits[0]["results"] for audit in audits)
            png = client.get(url + "/dashboard/image", timeout=30)
            assert png.status_code == 200, png.text
            assert Image.open(BytesIO(png.content)).size == (800, 600)
            statuses = [client.get(address + "/status", timeout=10).json() for address in manager.nodes.values()]
            metrics = {s["node_id"]: {"term": s["current_term"], "storage": s["storage"],
                       "max_event_loop_lag_ms": s["max_event_loop_lag_ms"]} for s in statuses}
            print(json.dumps({"chaos": chaos, "seconds_after_startup": round(elapsed, 2), "nodes": metrics}), flush=True)
            terms = [s["current_term"] for s in statuses]
            time.sleep(8)
            stable = [client.get(address + "/status", timeout=10).json() for address in manager.nodes.values()]
            assert [s["current_term"] for s in stable] == terms, "Unexpected election after recovery"
            if not chaos:
                assert all(s["storage"]["entries_written"] == s["log_length"] for s in stable)
            return png.content


if __name__ == "__main__":
    normal = run_workload(False)
    recovered = run_workload(True)
    assert normal == recovered, "Chaos changed the final image"
    print("800x600 Docker runs passed: identical PNGs, 48 completed tiles on every replica, stable leadership after recovery.")
