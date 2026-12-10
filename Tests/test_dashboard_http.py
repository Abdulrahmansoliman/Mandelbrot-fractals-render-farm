import time
from io import BytesIO
from tempfile import TemporaryDirectory

import requests
from PIL import Image

from cluster.manager import ClusterManager
from renderer.mandelbrot import MandelbrotRenderer
from renderer.image_assembler import ImageAssembler
from Tests.test_cluster_manager import free_addresses, post_control, running_controls
from Tests.test_raft_cluster import wait_for_leader, wait_for_status


def wait_for_dashboard(client, url, predicate, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = client.get(f"{url}/dashboard/state", timeout=5)
        response.raise_for_status()
        state = response.json()
        if predicate(state):
            return state
        time.sleep(0.1)
    raise AssertionError(f"Dashboard did not reach expected state: {state}")


def test_dashboard():
    with TemporaryDirectory() as directory, requests.Session() as client:
        client.trust_env = False
        nodes = free_addresses(3)
        manager = ClusterManager(nodes, directory, worker_count=1, task_timeout=60)
        with running_controls(manager) as controls:
            post_control(client, controls, "/workers/worker_1/kill")
            leader = wait_for_leader(client, nodes, list(manager.node_processes.values()))
            leader_id = leader["node_id"]
            assert "Distributed Systems Lab" in client.get(controls, timeout=3).text
            assert client.get(f"{controls}/dashboard/static/app.js", timeout=3).status_code == 200
            response = client.post(f"{controls}/dashboard/jobs", json={"width": 65, "height": 41, "tile_size": 32, "max_iterations": 40}, timeout=20)
            assert response.status_code == 200, response.text
            job = response.json()["job"]
            state = wait_for_dashboard(client, controls, lambda state: state["preview"] is not None)
            assert len(state["preview"]["tasks"]) == 6
            assert "result" not in state["preview"]["tasks"][0]
            job_id = state["preview"]["job_id"]
            query = {"node_id": leader_id, "job_id": job_id}
            assert client.get(f"{controls}/dashboard/tiles/0", params=query, timeout=5).status_code == 409
            assignment = client.post(f"{nodes[leader_id]}/tasks/request", json={"worker_id": "manual_worker"}, timeout=10).json()
            pixels = MandelbrotRenderer(job).render_tile(assignment["task"])
            response = client.post(f"{nodes[leader_id]}/tasks/complete", json={"worker_id": "manual_worker", "task_id": 0, "attempt": assignment["attempt"], "result": pixels}, timeout=10)
            assert response.json()["accepted"]
            state = wait_for_dashboard(client, controls, lambda state: state["preview"]["counts"]["COMPLETED"] == 1)
            response = client.get(f"{controls}/dashboard/tiles/0", params=query, timeout=5)
            assert response.status_code == 200, response.text
            with Image.open(BytesIO(response.content)) as tile:
                assert tile.size == (32, 32)
            assert response.headers["Cache-Control"] == "no-store"
            for url in nodes.values():
                wait_for_status(client, url, lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 1, list(manager.node_processes.values()))
            before = client.get(f"{nodes[leader_id]}/status", timeout=3).json()["log_length"]
            for _ in range(4):
                state = client.get(f"{controls}/dashboard/state", timeout=5).json()
                assert state["preview"]["counts"]["COMPLETED"] == 1
                assert client.get(f"{controls}/dashboard/tiles/0", params=query, timeout=5).status_code == 200
            after = client.get(f"{nodes[leader_id]}/status", timeout=3).json()["log_length"]
            assert before == after, "Polling the UI must not append synchronization commands"

            post_control(client, controls, f"/nodes/{leader_id}/kill")
            state = wait_for_dashboard(client, controls, lambda state: not next(node for node in state["nodes"] if node["node_id"] == leader_id)["alive"])
            assert state["preview"]["counts"]["COMPLETED"] == 1
            query["node_id"] = state["preview_source"]
            assert client.get(f"{controls}/dashboard/tiles/0", params=query, timeout=5).status_code == 200
            surviving = {key: value for key, value in nodes.items() if key != leader_id}
            replacement = wait_for_leader(client, surviving, [manager.node_processes[key] for key in surviving], minimum_term=leader["current_term"] + 1)
            post_control(client, controls, f"/nodes/{leader_id}/restart")
            post_control(client, controls, "/workers/worker_1/restart")
            state = wait_for_dashboard(client, controls, lambda state: state["preview"]["counts"]["COMPLETED"] == 6)
            response = client.get(f"{controls}/dashboard/image?download=true", timeout=20)
            assert response.status_code == 200, response.text
            whole = {"task": {"row_start": 0, "row_end": 41, "col_start": 0, "col_end": 65}}
            whole["result"] = MandelbrotRenderer(job).render_tile(whole["task"])
            expected = ImageAssembler(job).assemble([whole])
            with Image.open(BytesIO(response.content)) as image:
                assert image.size == (65, 41)
                assert image.tobytes() == expected.tobytes()
            assert "attachment" in response.headers["Content-Disposition"]
            assert client.post(f"{controls}/dashboard/jobs", json={"width": 10, "height": 10}, timeout=20).status_code == 409
            assert client.get(f"{controls}/dashboard/tiles/0", params={"node_id": "unknown", "job_id": job_id}, timeout=5).status_code == 404

            remaining = next(node for node in nodes if node not in (leader_id, replacement["node_id"]))
            post_control(client, controls, f"/nodes/{leader_id}/kill")
            post_control(client, controls, f"/nodes/{remaining}/kill")
            state = client.get(f"{controls}/dashboard/state", timeout=5).json()
            assert state["preview"]["counts"]["COMPLETED"] == 6
            response = client.get(f"{controls}/dashboard/image", timeout=20)
            assert response.status_code == 503, "Final download still requires an authoritative leader operation"
    print("Dashboard served assets, partial tiles and a pixel-correct PNG; monitoring survived leader loss and restart without log writes!")


if __name__ == "__main__":
    test_dashboard()
