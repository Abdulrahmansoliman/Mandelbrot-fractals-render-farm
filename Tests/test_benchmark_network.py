from pathlib import Path
from tempfile import TemporaryDirectory

import requests

from cluster.manager import ClusterManager
from Tests.test_benchmark_http import await_comparison
from Tests.test_cluster_manager import free_addresses
from Tests.test_simulation import dashboard


def test_benchmark_network():
    with TemporaryDirectory() as temporary, requests.Session() as client:
        client.trust_env = False
        manager = ClusterManager(free_addresses(3), Path(temporary) / "raft", worker_count=2)
        with dashboard(manager) as (url, simulation):
            info = client.get(url + "/simulation", timeout=3).json()
            payload = {"run_id": info["run_id"], "worker_count": 2, "task_timeout": 15,
                       "job": {"width": 128, "height": 96, "tile_size": 16, "max_iterations": 1000},
                       "timeout_seconds": 100, "failure_progress": 0.25, "restart_after": 3,
                       "delay_ms": 300, "loss_percent": 100}
            scenarios = ("network_delay", "request_loss", "response_loss", "worker_disconnect", "leader_partition", "total_partition")
            for scenario in scenarios:
                partition = scenario in ("leader_partition", "total_partition")
                response = client.post(url + "/benchmarks", json={**payload, "scenario": scenario,
                                       "restart_after": 8 if partition else 3}, timeout=3)
                assert response.status_code == 202, response.text
                identifier = response.json()["benchmark_id"]
                result = await_comparison(client, url, identifier, timeout=260)
                assert result["status"] == "finished", result
                for run in result["runs"]:
                    print("CHECKING", scenario, run["mode"], run["status"], flush=True)
                    if partition and run["mode"] == "single":
                        assert run["status"] == "not_applicable" and run["simulation_id"] is None
                        continue
                    assert run["failure_injected"] and run["status"] == "completed", run
                    assert run["missing_results"] == 0 and run["completed_tiles"] == 48, run
                    assert run["lost_accepted_results"] == 0, run
                    assert run["recovery_seconds"] is not None, run
                    assert run["restored_at_seconds"] > run["failure_at_seconds"], run
                    timeline = run["timeline"]
                    assert timeline["accepted_completions"] == 48, run
                    assert sum(sample["completed"] for sample in timeline["samples"]) == 48
                    kinds = {marker["kind"] for marker in timeline["markers"]}
                    assert {"failure", "restore", "recovery"} <= kinds, run
                    evidence = {"network_delay": "delayed", "request_loss": "dropped_requests",
                                "response_loss": "dropped_replies"}.get(scenario, "blocked")
                    assert timeline["network_events"].get(evidence, 0) > 0, run
                    if run["mode"] == "raft":
                        assert run["lost_committed_operations"] == 0, run
                        assert run["replicas_caught_up"] is True, run
                        assert {"election", "leader"} <= kinds
                        assert any(marker["kind"] == "leader" and marker["seconds"] < 0 for marker in timeline["markers"])
                    if partition:
                        assert any(marker["kind"] == "leader" and marker["seconds"] > run["failure_at_seconds"] for marker in timeline["markers"]), run
                    print("MEASURED", scenario, run["mode"], run["completion_seconds"], timeline["network_events"], flush=True)
                assert client.get(url + f"/benchmarks/{identifier}/export", timeout=5).json()["runs"] == result["runs"]
                assert not simulation.benchmark_running
    print("Network benchmarks passed: actual delays, request/reply loss, worker disconnection, leader isolation and total partition, restoration, audits and saved charts.")


if __name__ == "__main__":
    test_benchmark_network()
