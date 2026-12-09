from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import requests

from cluster.manager import ClusterManager
from dashboard.gateway import DashboardGateway


def test_parallel_start_and_readiness():
    with TemporaryDirectory() as directory:
        manager = ClusterManager({f"node_{i}": f"http://127.0.0.1:{8010+i}" for i in range(1, 4)}, directory)
        order = []
        try:
            with patch.object(manager, "_spawn_node", side_effect=lambda node, listener: order.append(("spawn", node))), \
                    patch.object(manager, "_wait_until_ready", side_effect=lambda node: order.append(("ready", node))), \
                    patch.object(manager.worker_manager, "start"):
                manager.start()
            assert order[:3] == [("spawn", node) for node in manager.nodes]
            assert order[3:] == [("ready", node) for node in manager.nodes]

            manager.node_processes["node_1"] = Mock(pid=123)
            manager.node_startup["node_1"] = {"state": "starting", "started": 0}
            assert manager.startup_timeout == 30
            with patch("cluster.manager.requests.Session") as session, patch("cluster.manager.time.monotonic", return_value=31):
                session.return_value.__enter__.return_value.get.return_value.status_code = 200
                manager._wait_until_ready("node_1")
                assert manager.get_startup_status()["node_1"]["state"] == "ready"
                session.return_value.__enter__.return_value.get.side_effect = requests.Timeout()
                try:
                    manager._wait_until_ready("node_1")
                except RuntimeError as error:
                    assert "30 seconds" in str(error)
                else:
                    raise AssertionError("An unresponsive process must still time out")
        finally:
            manager.node_processes.clear()
            manager.stop()


def test_status_failures_are_clear():
    gateway = DashboardGateway(Mock())
    process = {"alive": True, "pid": 1}
    for error, message in [(requests.Timeout(), "within 2 seconds"),
                           (requests.ConnectionError(), "connect to the HTTP server")]:
        with patch.object(gateway, "_request", side_effect=error):
            result = gateway._observe_node(("node_1", process))
            assert result["alive"] and not result["reachable"]
            assert message in result["error"]


if __name__ == "__main__":
    test_parallel_start_and_readiness()
    test_status_failures_are_clear()
    print("Startup checks passed: launch all nodes before waiting, final readiness check, recovery timeout and clear status failures.")
