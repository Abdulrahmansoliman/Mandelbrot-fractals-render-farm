import time
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
from PIL import Image

from cluster.manager import ClusterManager
from Tests.test_cluster_manager import free_addresses
from Tests.test_simulation import dashboard


def test_slow_demo():
    with TemporaryDirectory() as temporary, requests.Session() as client:
        client.trust_env = False
        manager = ClusterManager(free_addresses(3), Path(temporary) / "raft", worker_count=1)
        with dashboard(manager) as (url, simulation), ThreadPoolExecutor(max_workers=1) as pool:
            initial = client.get(url + "/simulation", timeout=3).json()
            payload = {"run_id": initial["run_id"], "worker_count": 1, "task_timeout": 30, "speed_factor": 3,
                       "job": {"width": 16, "height": 16, "tile_size": 16, "max_iterations": 10}}
            future = pool.submit(requests.post, url + "/simulation/new", json=payload, timeout=100)
            early_events = []
            cursor = 0
            observed_run = initial["run_id"]
            deadline = time.monotonic() + 90
            while not future.done() and time.monotonic() < deadline:
                info = client.get(url + "/simulation", timeout=3).json()
                if observed_run != info["run_id"]:
                    observed_run, cursor = info["run_id"], 0
                page = client.get(url + f"/events?after={cursor}&limit=500", timeout=3).json()
                if page["run_id"] == observed_run:
                    cursor = page["next_cursor"]
                    early_events.extend(page["events"])
                time.sleep(0.1)
            response = future.result(timeout=5)
            assert response.status_code == 200, response.text
            assert response.json()["settings"]["speed_factor"] == 3
            types = {event["event_type"] for event in early_events}
            assert "raft.election_started" in types, types
            assert "raft.vote_decided" in types, types
            assert "raft.leader_elected" in types, types
            print("First election and votes were readable while startup was still in progress.", flush=True)

            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                state = client.get(url + "/dashboard/state", timeout=5).json()
                if state["preview"] and state["preview"]["counts"]["COMPLETED"] == 1:
                    break
                time.sleep(0.3)
            else:
                raise AssertionError("Slow demo did not finish its tile")
            assert state["preview"]["counts"]["FAILED"] == 0
            png = client.get(url + "/dashboard/image", timeout=10)
            assert png.status_code == 200, png.text
            with Image.open(BytesIO(png.content)) as image:
                assert image.size == (16, 16)
            assert all(process.is_alive() for process in simulation.manager.node_processes.values())
            print("Slow demo completed a committed image with three live coordinators.", flush=True)


if __name__ == "__main__":
    test_slow_demo()
