import unittest
from types import SimpleNamespace

from statistics_lab.audit import audit_state, lost_entries
from statistics_lab.events import EventStatistics
from protocols.single_coordinator import SingleCoordinator


def event(kind, seconds=0, **fields):
    return {"event_id": f"{kind}-{seconds}-{fields.get('node_id', 'node_1')}", "event_type": kind,
            "timestamp": f"2026-12-10T12:00:{seconds:02d}+00:00", "message": kind,
            "start_id": "process", "run_id": "run", "node_id": "node_1", **fields}


class StatisticsTests(unittest.TestCase):
    def test_replica_replay_and_http_retries_do_not_inflate_computation_counts(self):
        statistics = EventStatistics()
        for attempt in (1, 2):
            for node in ("node_1", "node_2", "node_3"):
                statistics.add(event("queue.command_applied", attempt, node_id=node, log_index=attempt,
                                     command_type="ASSIGN_TASK", task_id=0, attempt=attempt, job_id="job", entry_term=1))
            statistics.add(event("task.render_started", attempt, task_id=0, attempt=attempt))
        statistics.add(event("queue.command_applied", 5, log_index=3, task_id=0, command_type="ASSIGN_TASK", attempt=3, replay=True))
        statistics.add(event("task.completion_duplicate_confirmed", 6, task_id=0))
        statistics.add(event("network.send_started", 7))
        result = statistics.result()
        self.assertEqual(result["task_retries"], 1)
        self.assertEqual(result["duplicate_computations"], 1)
        self.assertEqual(result["completion_reply_retries"], 1)
        self.assertEqual(result["highlights"], [])
        self.assertEqual(result["recorded_events"], 11)

    def test_election_time_excludes_detection_and_failed_rounds(self):
        statistics = EventStatistics()
        statistics.add(event("process.kill_requested", 0))
        statistics.add(event("raft.election_started", 5, term=2))
        statistics.add(event("raft.election_started", 10, term=3))
        statistics.add(event("raft.leader_elected", 12, term=3))
        statistics.add(event("network.message_received", 13))
        statistics.add(event("network.recovery_observed", 14))
        result = statistics.result()
        self.assertEqual(result["election_seconds"], [2])
        self.assertEqual(result["elections_started"], 2)
        self.assertEqual(len(result["highlights"]), 4)

    def test_summary_separates_unexpected_exit_from_normal_cluster_shutdown(self):
        statistics = EventStatistics()
        statistics.add(event("process.exit_observed", 1, exit_code=1, process_pid=100))
        statistics.add(event("cluster.stopping", 2))
        statistics.add(event("process.exit_observed", 3, exit_code=-15, process_pid=200))
        statistics.add(event("cluster.stopped", 4))
        self.assertEqual([item["event_type"] for item in statistics.result()["highlights"]],
                         ["process.exit_observed", "cluster.stopped"])

    def test_checkpoint_audit_detects_changed_and_missing_entries(self):
        self.assertEqual(lost_entries(["a", "b", "c"], ["a", "x"]), 2)
        self.assertEqual(lost_entries(["a"], ["a", "b"]), 0)
        self.assertIsNone(lost_entries(None, []))
        self.assertIsNone(lost_entries(["a"], None))
        protocol = SingleCoordinator({"width": 2, "height": 2, "real_min": -2, "real_max": 1,
                                      "imag_min": -1, "imag_max": 1, "tile_size": 2, "max_iterations": 10})
        task = protocol.request_task("worker_1")
        protocol.complete_task(task["task"]["task_id"], "worker_1", [[1, 2], [3, 4]], 1)
        audit = audit_state(protocol)
        self.assertEqual(len(audit["results"]), 1)
        self.assertIsNone(audit["committed"])

    def test_raft_checkpoint_waits_for_current_term_commit_and_queue_application(self):
        coordinator = SimpleNamespace(queue=SimpleNamespace(tasks={}), applied_length=1)
        node = SimpleNamespace(current_role="Leader", current_term=2, commit_length=1,
                               logs=[{"term": 1, "msg": "old command"}])
        self.assertFalse(audit_state(coordinator, node)["ready"])
        node.logs.append({"term": 2, "msg": "current command"})
        node.commit_length = 2
        self.assertFalse(audit_state(coordinator, node)["ready"])
        coordinator.applied_length = 2
        self.assertTrue(audit_state(coordinator, node)["ready"])
        node.current_role = "Follower"
        self.assertFalse(audit_state(coordinator, node)["ready"])


if __name__ == "__main__":
    unittest.main()
