import json
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from statistics_lab.simulation_timeline import SimulationTimeline, timestamp
from statistics_lab.summary import SimulationSummary


def event(kind, seconds, **fields):
    time = datetime(2026, 12, 10, tzinfo=timezone.utc) + timedelta(seconds=seconds)
    return {"event_id": uuid4().hex, "event_type": kind, "timestamp": time.isoformat(),
            "node_id": "node_1", "message": kind, "start_id": "process", "run_id": "run", **fields}


class SimulationTimelineTests(unittest.TestCase):
    def test_saved_normal_run_has_charts_without_benchmark_and_stops_at_completion(self):
        with TemporaryDirectory() as directory:
            identifier = uuid4().hex
            run = Path(directory) / identifier
            run.mkdir()
            (run / "run.json").write_text(json.dumps({"run_id": identifier, "mode": "raft", "worker_count": 3}))
            completion = {"command_type": "COMPLETE_TASK", "task_id": 0, "job_id": "job", "log_index": 2}
            events = [event("raft.leader_elected", 0),
                      event("queue.command_applied", 1, command_type="CREATE_JOB", job_id="job", log_index=0),
                      event("process.kill_requested", 2), event("network.restored", 3),
                      event("queue.command_applied", 4, **completion),
                      event("queue.command_applied", 4.1, node_id="node_2", **completion),
                      event("job.finished", 5, completed_count=1, failed_count=0, log_index=2),
                      event("network.send_started", 500)]
            (run / "node.jsonl").write_text("\n".join(json.dumps({**item, "run_id": identifier}) for item in events) + "\n")
            result = SimulationSummary(directory).read(identifier)
            chart = result["timeline"]
            self.assertEqual(chart["duration_seconds"], 4)
            self.assertEqual(chart["accepted_completions"], 1)
            self.assertEqual(chart["markers"][0]["seconds"], -1)
            self.assertEqual([item["kind"] for item in chart["markers"]], ["leader", "failure", "restore"])
            self.assertEqual(sum(item["completed"] for item in chart["samples"]), 1)

    def test_restarts_use_saved_dates_and_replay_does_not_inflate_progress(self):
        start = timestamp(event("start", 0))
        chart = SimulationTimeline(start, start + 10)
        for seconds, process, replay in ((2, "first", False), (6, "second", True), (8, "second", False)):
            chart.add(event("queue.command_applied", seconds, command_type="COMPLETE_TASK",
                            task_id=0, start_id=process, replay=replay, monotonic_ns=1))
        result = chart.result()
        self.assertEqual(result["accepted_completions"], 2)
        self.assertEqual(result["samples"][2]["completed"], 1)
        self.assertEqual(result["samples"][8]["completed"], 1)

    def test_long_runs_are_bounded_and_last_bin_uses_actual_duration(self):
        start = timestamp(event("start", 0))
        chart = SimulationTimeline(start, start + 1200.5)
        chart.add(event("queue.command_applied", 1200.4, command_type="COMPLETE_TASK", task_id=0))
        result = chart.result()
        self.assertLessEqual(len(result["samples"]), 600)
        self.assertEqual(result["bucket_seconds"], 3)
        self.assertEqual(result["samples"][-1]["tiles_per_second"], 2)


if __name__ == "__main__":
    unittest.main()
