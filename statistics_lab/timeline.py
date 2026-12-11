import math
from collections import Counter


MARKERS = {
    "benchmark.failure_injected": "failure",
    "benchmark.fault_restored": "restore",
    "benchmark.work_resumed": "recovery",
    "benchmark.work_after_restore": "recovery",
    "raft.election_started": "election",
    "raft.leader_elected": "leader",
}


class BenchmarkTimeline:
    def __init__(self, started, ended, bucket_seconds=1):
        self.started = started
        self.duration = max(0, ended - started)
        self.bucket_seconds = bucket_seconds
        self.marker_types = MARKERS
        self.completions = {}
        self.markers = []
        self.network_events = Counter()

    def add(self, event):
        if event.get("replay") or not event.get("monotonic_ns"):
            return
        seconds = event["monotonic_ns"] / 1e9 - self.started
        if seconds > self.duration:
            return
        kind = event["event_type"]
        if kind in self.marker_types:
            self.markers.append({"seconds": round(seconds, 3), "kind": self.marker_types[kind],
                                 "node": event.get("node_id"), "message": event["message"]})
        if seconds < 0:
            return
        if kind == "queue.command_applied" and event.get("command_type") == "COMPLETE_TASK":
            identity = event.get("job_id") if event.get("log_index") is not None else event.get("start_id")
            key = (identity, event.get("task_id"))
            self.completions[key] = min(seconds, self.completions.get(key, seconds))
        if kind == "network.message_dropped":
            self.network_events["dropped_replies" if event.get("phase") == "reply" else "dropped_requests"] += 1
        elif kind == "network.message_delayed":
            self.network_events["delayed"] += 1
        elif kind == "network.message_blocked":
            self.network_events["blocked"] += 1

    def result(self):
        samples = []
        count = math.ceil(self.duration / self.bucket_seconds)
        bins = Counter(min(int(seconds / self.bucket_seconds), max(0, count - 1)) for seconds in self.completions.values())
        for index in range(count):
            start = index * self.bucket_seconds
            end = min(start + self.bucket_seconds, self.duration)
            samples.append({"start_seconds": start, "end_seconds": round(end, 6),
                            "completed": bins[index], "tiles_per_second": round(bins[index] / (end - start), 3)})
        return {"bucket_seconds": self.bucket_seconds, "duration_seconds": round(self.duration, 6), "samples": samples,
                "markers": sorted(self.markers, key=lambda marker: marker["seconds"]),
                "accepted_completions": len(self.completions), "network_events": dict(self.network_events),
                "note": "Recorded accepted completions in one-second bins (last bin uses its actual duration). Replica copies and HTTP duplicates count once. Recomputed results after a single-coordinator restart count again. Zero is worker release; negative times show startup elections. Same-host monotonic clocks align events. Missing buffered events can undercount throughput."}
