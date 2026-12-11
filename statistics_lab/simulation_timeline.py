import math
from datetime import datetime

from statistics_lab.timeline import BenchmarkTimeline, MARKERS


def timestamp(event):
    return datetime.fromisoformat(event["timestamp"]).timestamp()


class SimulationTimeline(BenchmarkTimeline):
    def __init__(self, started, ended):
        duration = max(0, ended - started)
        super().__init__(started, ended, bucket_seconds=max(1, math.ceil(duration / 600)))
        self.marker_types = {
            **MARKERS,
            "process.kill_requested": "failure",
            "process.restart_requested": "restore",
            "network.partition_created": "failure",
            "network.rules_changed": "failure",
            "network.restored": "restore",
            "network.recovery_observed": "recovery",
        }

    def add(self, event):
        super().add({**event, "monotonic_ns": int(timestamp(event) * 1e9)})

    def result(self):
        result = super().result()
        result["note"] = (
            "Zero is the recorded job creation; earlier elections appear before zero. "
            "The chart stops at recorded job completion, or the latest saved event if unfinished. "
            "Demo pacing and downtime are included. Saved wall-clock timestamps align restart sessions; "
            "clock changes may distort timings. Replica copies and HTTP duplicates count once. "
            "Recomputed results after a single-coordinator restart count again. "
            "Missing or lost buffered events can undercount the chart."
        )
        return result
