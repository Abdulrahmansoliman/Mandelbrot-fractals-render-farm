import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from cluster.network_actions import restore_network
from dashboard.recovery import RecoveryMonitor
from network.faults import FaultController
from Tests.test_recovery_monitor import nodes


class NetworkRestoreTests(unittest.TestCase):
    def test_restore_does_not_query_docker_or_nodes(self):
        with TemporaryDirectory() as directory:
            events = Mock()
            network = FaultController(Path(directory) / "network.json", ["node_1", "node_2", "node_3"])
            network.initialize()
            network.partition_all()
            manager = SimpleNamespace(network=network, events=events, recovery=RecoveryMonitor(events),
                                      get_status=Mock(side_effect=AssertionError("Docker must not be queried")))
            with patch("dashboard.gateway.DashboardGateway.get_state", side_effect=AssertionError("No live snapshot")):
                result = restore_network(manager)
            self.assertFalse(result["active"])
            self.assertEqual(network.get_status()["blocked_links"], [])
            manager.get_status.assert_not_called()
            self.assertEqual(manager.recovery.revision, result["revision"])
            events.record.assert_called_once()
            self.assertEqual(restore_network(manager)["revision"], result["revision"])
            events.record.assert_called_once()

    def test_failed_rule_write_does_not_report_recovery(self):
        manager = SimpleNamespace(network=Mock(), events=Mock(), recovery=Mock())
        manager.network.get_status.return_value = {"active": True}
        manager.network.restore.side_effect = OSError("disk write failed")
        with self.assertRaises(OSError):
            restore_network(manager)
        manager.recovery.restored.assert_not_called()
        manager.events.record.assert_not_called()

    def test_first_fresh_snapshot_is_baseline_not_new_progress(self):
        monitor = RecoveryMonitor(Mock())
        snapshot = nodes()
        rules = {"revision": 2, "blocked_links": []}
        with patch("dashboard.recovery.time.monotonic", return_value=10):
            monitor.restored(2)
        with patch("dashboard.recovery.time.monotonic", return_value=12):
            monitor.observe(snapshot, rules, 9)
            self.assertFalse(monitor.baseline_ready)
            unavailable = [{**node, "reachable": False} for node in snapshot]
            monitor.observe(unavailable, rules, 11)
            self.assertFalse(monitor.baseline_ready)
            first = monitor.observe(snapshot, rules, 11)
        self.assertTrue(monitor.baseline_ready)
        self.assertEqual(first["timing"]["majority_seconds"], 2)
        self.assertIsNone(first["timing"]["commit_seconds"])
        self.assertIsNone(first["timing"]["tile_seconds"])
        for node in snapshot:
            node["state"].update(commit_length=6, applied_length=6)
            node["state"]["counts"]["COMPLETED"] = 2
        with patch("dashboard.recovery.time.monotonic", return_value=14):
            later = monitor.observe(snapshot, rules, 13)
        self.assertEqual(later["timing"]["commit_seconds"], 4)
        self.assertEqual(later["timing"]["tile_seconds"], 4)


if __name__ == "__main__":
    unittest.main()
