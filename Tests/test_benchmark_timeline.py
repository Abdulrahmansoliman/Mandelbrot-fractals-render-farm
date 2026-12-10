import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from network.faults import FaultController
from statistics_lab.benchmark import BenchmarkSettings
from statistics_lab.scenarios import BenchmarkScenario, NETWORK_SCENARIOS
from statistics_lab.timeline import BenchmarkTimeline


def event(kind, seconds, **fields):
    return {"event_type": kind, "monotonic_ns": int((100 + seconds) * 1e9),
            "message": kind, "node_id": "node_1", "start_id": "first", **fields}


class BenchmarkTimelineTests(unittest.TestCase):
    def test_transient_windows_file_lock_does_not_abort_rule_update(self):
        with TemporaryDirectory() as directory:
            network = FaultController(Path(directory) / "network.json", ["node_1", "node_2"])
            network.initialize()
            replace = Path.replace
            calls = []

            def temporarily_locked(path, destination):
                calls.append(path)
                if len(calls) == 1:
                    raise PermissionError("Another process is reading the file")
                return replace(path, destination)

            with patch.object(Path, "replace", temporarily_locked):
                network.partition_all()
            self.assertEqual(len(calls), 2)
            self.assertTrue(network.get_status()["total_partition"])

            with patch.object(Path, "replace", side_effect=PermissionError("Still locked")) as replacement:
                with patch("network.faults.time.sleep"), self.assertRaises(PermissionError):
                    network.restore()
            self.assertEqual(replacement.call_count, 50)
            self.assertTrue(network.get_status()["total_partition"], "A failed replacement must leave the previous rules intact")

    def test_counts_acceptance_once_across_replicas_retries_and_replay(self):
        timeline = BenchmarkTimeline(100, 102.5)
        for seconds, node in ((0.4, "node_1"), (0.5, "node_2"), (0.6, "node_3")):
            timeline.add(event("queue.command_applied", seconds, node_id=node, job_id="job", log_index=2,
                               command_type="COMPLETE_TASK", task_id=0))
        timeline.add(event("queue.command_applied", 1.2, job_id="job", log_index=8, command_type="COMPLETE_TASK", task_id=0))
        timeline.add(event("queue.command_applied", 1.4, job_id="job", log_index=9, command_type="COMPLETE_TASK", task_id=1, replay=True))
        timeline.add(event("queue.command_applied", 2.2, job_id="job", log_index=9, command_type="COMPLETE_TASK", task_id=1))
        timeline.add(event("task.render_finished", 1.8, task_id=3))
        timeline.add(event("queue.command_applied", 3, task_id=4, command_type="COMPLETE_TASK"))
        data = timeline.result()
        self.assertEqual([sample["completed"] for sample in data["samples"]], [1, 0, 1])
        self.assertEqual([sample["tiles_per_second"] for sample in data["samples"]], [1, 0, 2])
        self.assertEqual(data["accepted_completions"], 2)

    def test_restart_recomputation_is_distinct_and_startup_elections_keep_negative_times(self):
        timeline = BenchmarkTimeline(100, 103)
        timeline.add(event("raft.leader_elected", -2))
        timeline.add(event("benchmark.failure_injected", 1))
        timeline.add(event("benchmark.fault_restored", 2))
        timeline.add(event("benchmark.work_resumed", 2.4))
        for seconds, process in ((0.5, "first"), (0.7, "first"), (2.4, "restarted")):
            timeline.add(event("queue.command_applied", seconds, start_id=process, task_id=0, command_type="COMPLETE_TASK"))
        timeline.add(event("network.message_dropped", 1.1, phase="send"))
        timeline.add(event("network.message_dropped", 1.2, phase="reply"))
        data = timeline.result()
        self.assertEqual(data["accepted_completions"], 2)
        self.assertEqual([item["kind"] for item in data["markers"]], ["leader", "failure", "restore", "recovery"])
        self.assertEqual(data["markers"][0]["seconds"], -2)
        self.assertEqual(data["network_events"], {"dropped_requests": 1, "dropped_replies": 1})

    def test_scenarios_change_real_fault_rules_and_cleanup_restores_them(self):
        with TemporaryDirectory() as directory:
            network = FaultController(Path(directory) / "network.json", ["node_1", "node_2", "node_3"], ["worker_1", "worker_2"])
            network.initialize()
            manager = SimpleNamespace(network=network, events=SimpleNamespace(record=lambda *args, **kwargs: None))
            for name in NETWORK_SCENARIOS:
                settings = BenchmarkSettings(job={"width": 8, "height": 8}, scenario=name, delay_ms=500, loss_percent=100)
                scenario = BenchmarkScenario(manager, settings)
                target = "worker_1" if name == "worker_disconnect" else "node_1"
                scenario.inject(target)
                self.assertTrue(network.get_status()["active"], name)
                if name in ("network_delay", "request_loss", "response_loss", "worker_disconnect"):
                    policy = network.link_policy("worker_1", "node_2")
                    key = {"network_delay": "delay_ms", "request_loss": "request_loss_percent",
                           "response_loss": "response_loss_percent", "worker_disconnect": "blocked"}[name]
                    self.assertTrue(policy[key], name)
                    self.assertFalse(network.link_policy("node_1", "node_2")["blocked"])
                if name == "total_partition":
                    self.assertTrue(network.get_status()["total_partition"])
                scenario.cleanup()
                self.assertFalse(network.get_status()["active"], name)
                scenario.cleanup()


if __name__ == "__main__":
    unittest.main()
