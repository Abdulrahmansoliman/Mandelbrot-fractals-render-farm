import time
import unittest
from contextlib import contextmanager
from threading import RLock
from types import SimpleNamespace
from unittest.mock import Mock, patch

from pydantic import ValidationError

from cluster.chaos_actions import ChaosActions
from cluster.chaos_plan import ChaosStep, validate_plan
from cluster.chaos_runner import ChaosRunner
from cluster.simulation import SimulationSettings


class Simulation:
    def __init__(self):
        self.lock = RLock()
        self.manager = SimpleNamespace(run_id="test", events=Mock())

    @contextmanager
    def access(self):
        with self.lock:
            yield self.manager


class ChaosTests(unittest.TestCase):
    def test_validation(self):
        for data in ({"after_seconds": -1}, {"after_seconds": float("inf")},
                     {"request_loss_percent": 101}, {"action": "delete_database"},
                     {"blocked": "false"}, {"delay_ms": 1.5}):
            with self.assertRaises(ValidationError):
                ChaosStep.model_validate({"after_seconds": 1, "action": "partition_all", **data})
        with self.assertRaises(ValidationError):
            SimulationSettings(chaos_plan=[{"after_seconds": 1, "action": "kill_leader"}] * 31)
        for action, source, target in [("kill_worker", "worker_3", ""),
                                       ("kill_node", "missing", ""),
                                       ("block_link", "node_1", "node_1"),
                                       ("configure_link", "worker_1", "worker_2")]:
            step = ChaosStep(after_seconds=1, action=action, source=source, target=target)
            with self.assertRaises(ValueError):
                validate_plan([step], ["node_1", "node_2"], 2, "raft")
        valid = ChaosStep(after_seconds=1, action="configure_link", source="worker_2", target="all")
        validate_plan([valid], ["node_1", "node_2"], 2, "raft")
        with self.assertRaises(ValueError):
            validate_plan([valid], ["node_1"], 2, "single")

    def test_execution_order_and_failed_action_does_not_skip_recovery(self):
        simulation = Simulation()
        steps = [ChaosStep(after_seconds=0.03, action="restore_network"),
                 ChaosStep(after_seconds=0, action="kill_leader"),
                 ChaosStep(after_seconds=0, action="partition_all")]
        runner = ChaosRunner(simulation, simulation.manager, steps)
        calls = []

        def execute(step):
            calls.append(step.action)
            if step.action == "kill_leader":
                raise RuntimeError("No leader available")
            return {"status": "completed", "detail": step.action}

        runner.actions.execute = execute
        with simulation.access():
            runner.start()
        runner.thread.join(2)
        self.assertFalse(runner.thread.is_alive())
        self.assertEqual(calls, ["kill_leader", "partition_all", "restore_network"])
        status = runner.get_status()
        self.assertEqual(status["phase"], "finished")
        self.assertEqual([step["status"] for step in status["steps"]], ["failed", "completed", "completed"])
        self.assertIn("No leader", status["steps"][0]["detail"])
        self.assertGreaterEqual(status["steps"][2]["actual_seconds"], 0.03)

    def test_cancel_releases_wait_and_cannot_touch_replacement_run(self):
        simulation = Simulation()
        runner = ChaosRunner(simulation, simulation.manager, [ChaosStep(after_seconds=60, action="kill_leader")])
        runner.actions.execute = Mock()
        with simulation.access():
            runner.start()
            runner.cancel()
            simulation.manager = SimpleNamespace(run_id="replacement")
        runner.thread.join(1)
        self.assertFalse(runner.thread.is_alive())
        runner.actions.execute.assert_not_called()
        self.assertEqual(runner.get_status()["steps"][0]["status"], "cancelled")
        elapsed = runner.get_status()["elapsed_seconds"]
        time.sleep(0.02)
        self.assertEqual(runner.get_status()["elapsed_seconds"], elapsed)

    def test_dynamic_leader_and_restart_target(self):
        manager = Mock()
        manager.kill_node.return_value = True
        manager.restart_node.return_value = True
        actions = ChaosActions(manager)
        with self.assertRaises(RuntimeError):
            actions.execute(ChaosStep(after_seconds=0, action="restart_killed_leader"))
        with patch("cluster.chaos_actions.DashboardGateway") as gateway:
            gateway.return_value.get_state.return_value = {"leader_id": "node_2"}
            actions.execute(ChaosStep(after_seconds=0, action="kill_leader"))
            gateway.return_value.get_state.return_value = {"leader_id": "node_3"}
            actions.execute(ChaosStep(after_seconds=0, action="restart_killed_leader"))
            manager.kill_node.assert_called_once_with("node_2")
            manager.restart_node.assert_called_once_with("node_2")
            gateway.return_value.get_state.return_value = {"leader_id": None}
            with self.assertRaises(RuntimeError):
                actions.execute(ChaosStep(after_seconds=0, action="isolate_leader"))


if __name__ == "__main__":
    unittest.main()
