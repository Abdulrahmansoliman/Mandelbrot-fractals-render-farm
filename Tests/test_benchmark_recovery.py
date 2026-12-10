from pathlib import Path
from tempfile import TemporaryDirectory

import requests

from cluster.manager import ClusterManager
from Tests.test_benchmark_http import await_comparison
from Tests.test_cluster_manager import free_addresses
from Tests.test_simulation import dashboard


def test_benchmark_recovery():
    with TemporaryDirectory() as temporary, requests.Session() as client:
        client.trust_env = False
        manager = ClusterManager(free_addresses(3), Path(temporary) / "raft", worker_count=2)
        with dashboard(manager) as (url, simulation):
            info = client.get(url + "/simulation", timeout=3).json()
            payload = {"run_id": info["run_id"], "worker_count": 2, "task_timeout": 5,
                       "job": {"width": 128, "height": 96, "tile_size": 16, "max_iterations": 1000},
                       "timeout_seconds": 90, "failure_progress": 0.25, "restart_after": 1}
            for scenario in ("coordinator_crash", "worker_crash"):
                response = client.post(url + "/benchmarks", json={**payload, "scenario": scenario}, timeout=3)
                assert response.status_code == 202, response.text
                result = await_comparison(client, url, response.json()["benchmark_id"], timeout=220)
                assert result["status"] == "finished", result
                for run in result["runs"]:
                    print("MEASURED", scenario, run, flush=True)
                    assert run["failure_injected"], run
                    assert run["status"] == "completed", run
                    assert run["missing_results"] == 0 and run["completed_tiles"] == 48, run
                    assert run["recovery_seconds"] > 0, run
                    if run["mode"] == "raft":
                        assert run["lost_committed_operations"] == 0, run
                        assert run["lost_accepted_results"] == 0, run
                    elif scenario == "coordinator_crash":
                        assert run["lost_accepted_results"] > 0, run
                        assert run["duplicate_computations"] > 0, run
                        assert run["lost_committed_operations"] is None, run
                assert not simulation.benchmark_running
    print("Recovery benchmarks passed: actual worker/coordinator crashes, restarts, bounded audits and completed workloads in both modes.")


if __name__ == "__main__":
    test_benchmark_recovery()
