from collections import Counter
from datetime import datetime


def seconds_between(first, last):
    if first.get("start_id") == last.get("start_id") and first.get("monotonic_ns") and last.get("monotonic_ns"):
        return max(0, (last["monotonic_ns"] - first["monotonic_ns"]) / 1e9)
    return max(0, (datetime.fromisoformat(last["timestamp"]) - datetime.fromisoformat(first["timestamp"])).total_seconds())


class EventStatistics:
    def __init__(self):
        self.assignments = Counter()
        self.computations = Counter()
        self.finished_computations = Counter()
        self.commands = set()
        self.elections = {}
        self.election_seconds = []
        self.highlights = []
        self.highlight_keys = set()
        self.counts = Counter()
        self.job_started = None
        self.job_finished = None
        self.job_state_index = -1
        self.job_retried = False
        self.recorded_events = 0
        self.stopping_runs = set()
        self.killed_processes = set()

    def add(self, event):
        self.recorded_events += 1
        kind = event["event_type"]
        if event.get("replay"):
            return
        self.counts[kind] += 1
        if kind == "cluster.stopping":
            self.stopping_runs.add(event.get("run_id"))
        if kind == "cluster.started":
            self.stopping_runs.discard(event.get("run_id"))
        if kind == "process.kill_requested":
            self.killed_processes.add((event.get("run_id"), event.get("process_pid")))
        task = event.get("task_id")
        if kind == "task.render_started":
            self.computations[task] += 1
        if kind == "task.render_finished":
            self.finished_computations[task] += 1
        if kind == "queue.command_applied":
            command = event.get("command_type")
            if event.get("log_index") is not None:
                key = (event.get("job_id"), event["log_index"], event.get("entry_term"), command)
            else:
                key = (event.get("start_id"), task, event.get("attempt"), command)
            if key in self.commands:
                return
            self.commands.add(key)
            if command == "ASSIGN_TASK":
                self.assignments[task] += 1
            if command == "CREATE_JOB" and self.job_started is None:
                self.job_started = event
            if command == "EXPIRE_TASK":
                self.highlight(event, ("expiry", key))
            if command == "RETRY_FAILED_TASK":
                if event.get("log_index", self.job_state_index) >= self.job_state_index:
                    self.job_finished = None
                    self.job_retried = True
                    self.job_state_index = event.get("log_index", self.job_state_index)
                self.highlight(event, ("retry_failed", key))
            if command == "CREATE_JOB":
                self.highlight(event, ("job", event.get("job_id", event.get("run_id"))))
        if kind == "job.finished":
            if (event.get("log_index", self.job_state_index) >= self.job_state_index
                    and (self.job_finished is None or event.get("log_index", self.job_state_index) > self.job_state_index)):
                self.job_finished = event
                self.job_state_index = event.get("log_index", self.job_state_index)
            self.highlight(event, ("finished", event.get("job_id", event.get("run_id")),
                                   event.get("log_index"), event.get("failed_count")))
        election = (event.get("run_id"), event.get("node_id"), event.get("start_id"), event.get("term"))
        if kind == "raft.election_started":
            self.elections[election] = event
            self.highlight(event, ("first_election", *election[:3]))
        if kind == "raft.leader_elected":
            if election in self.elections:
                self.election_seconds.append(round(seconds_between(self.elections[election], event), 4))
            self.highlight(event)
        important = {
            "simulation.paused", "simulation.resumed",
            "cluster.started", "cluster.stopped", "process.kill_requested", "process.restart_requested",
            "process.startup_timeout", "worker.error", "network.partition_created", "network.rules_changed",
            "network.restored", "network.recovery_observed", "chaos.started", "chaos.action_finished",
            "chaos.cancelled", "chaos.finished", "recording.gap", "recording.error",
            "benchmark.failure_injected", "benchmark.work_resumed", "benchmark.fault_restored",
            "benchmark.work_after_restore", "benchmark.finished", "queue.restored",
        }
        if kind in important:
            self.highlight(event)
        if (kind == "process.exit_observed" and event.get("exit_code") not in (None, 0)
                and event.get("run_id") not in self.stopping_runs
                and (event.get("run_id"), event.get("process_pid")) not in self.killed_processes):
            self.highlight(event)
        if kind in ("command.commit_timeout", "task.completion_rejected", "task.result_rejected"):
            self.highlight(event, (event.get("run_id"), kind, event.get("task_id")))

    def highlight(self, event, key=None):
        key = key or event["event_id"]
        if key not in self.highlight_keys:
            self.highlight_keys.add(key)
            self.highlights.append({key: event.get(key) for key in
                                    ("timestamp", "node_id", "event_type", "message", "event_id", "run_id")})

    def result(self):
        return {
            "task_retries": sum(max(0, count - 1) for count in self.assignments.values()),
            "duplicate_computations": sum(max(0, count - 1) for count in self.computations.values()),
            "duplicate_finished_computations": sum(max(0, count - 1) for count in self.finished_computations.values()),
            "completion_reply_retries": self.counts["task.completion_duplicate_confirmed"],
            "rejected_results": self.counts["task.result_rejected"],
            "elections_started": self.counts["raft.election_started"],
            "leaders_elected": self.counts["raft.leader_elected"],
            "outcome": ("Finished with failed tasks" if self.job_finished.get("failed_count", 0) else "All tiles completed")
            if self.job_finished else "In progress after DLQ retry" if self.job_retried else "No recorded job completion",
            "completed_tiles": self.job_finished.get("completed_count") if self.job_finished else None,
            "failed_tiles": self.job_finished.get("failed_count") if self.job_finished else None,
            "election_seconds": self.election_seconds,
            "job_duration_seconds": round(seconds_between(self.job_started, self.job_finished), 3)
            if self.job_started and self.job_finished else None,
            "highlights": self.highlights[-150:], "highlight_count": len(self.highlights),
            "recorded_events": self.recorded_events,
        }
