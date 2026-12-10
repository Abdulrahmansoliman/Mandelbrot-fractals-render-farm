import time
from pathlib import Path
from tempfile import TemporaryDirectory

import requests

from cluster.manager import ClusterManager
from Tests.test_cluster_manager import free_addresses
from Tests.test_simulation import dashboard


def await_comparison(client, url, identifier, timeout=100):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        items = client.get(url + "/benchmarks", timeout=10).json()["benchmarks"]
        result = next(item for item in items if item["benchmark_id"] == identifier)
        if result["status"] != "running":
            return result
        time.sleep(0.2)
    raise AssertionError(f"Benchmark timed out: {result}")


def test_benchmark_http():
    with TemporaryDirectory() as temporary, requests.Session() as client:
        client.trust_env = False
        manager = ClusterManager(free_addresses(3), Path(temporary) / "raft", worker_count=2)
        with dashboard(manager) as (url, simulation):
            info = client.get(url + "/simulation", timeout=3).json()
            payload = {"run_id": info["run_id"], "worker_count": 2, "task_timeout": 5,
                       "job": {"width": 32, "height": 32, "tile_size": 8, "max_iterations": 20}, "timeout_seconds": 30}
            assert client.post(url + "/benchmarks", json={**payload, "run_id": "stale"}, timeout=3).status_code == 409
            assert client.post(url + "/benchmarks", json={**payload, "repetitions": 0}, timeout=3).status_code == 422
            response = client.post(url + "/benchmarks", json=payload, timeout=3)
            assert response.status_code == 202, response.text
            identifier = response.json()["benchmark_id"]
            assert client.post(url + "/simulation/restart", json={"run_id": info["run_id"]}, timeout=3).status_code == 409
            result = await_comparison(client, url, identifier)
            assert result["status"] == "finished", result
            assert len(result["runs"]) == 2
            for run in result["runs"]:
                assert run["status"] == "completed", run
                assert run["completion_seconds"] > 0 and run["tiles_per_second"] > 0, run
                assert run["completed_tiles"] == 16 and run["missing_results"] == 0, run
                assert run["lost_accepted_results"] == 0, run
                assert run["lost_committed_operations"] == (0 if run["mode"] == "raft" else None), run
                assert run["task_retries"] == 0 and run["duplicate_computations"] == 0, run
                assert run["recovery_seconds"] is None
                summary = client.get(url + f"/dashboard/summary/{run['simulation_id']}", timeout=10)
                assert summary.status_code == 200, summary.text
                data = summary.json()
                assert data["highlights"] and data["benchmarks"][0]["run_id"] == run["run_id"]
                assert not any(event["event_type"] == "network.send_started" for event in data["highlights"])
            assert client.get(url + f"/benchmarks/{identifier}/export", timeout=5).json()["benchmark_id"] == identifier
            assert not simulation.benchmark_running

            response = client.post(url + "/benchmarks", json=payload, timeout=3)
            cancelled = response.json()["benchmark_id"]
            assert client.post(url + f"/benchmarks/{cancelled}/cancel", timeout=3).status_code == 200
            assert await_comparison(client, url, cancelled)["status"] == "cancelled"
            assert not simulation.benchmark_running
    print("Benchmarks passed: equal-workload real single/Raft runs, measured throughput, result/log audits, saved summaries, export, exclusivity and cancellation.")


if __name__ == "__main__":
    test_benchmark_http()
