from threading import Lock
import time

from task.errors import InvalidResultError, TaskNotFoundError
from task.task import Task
from tile_generator.tile_generator import TileGenerator
from events import EventRecorder


class SingleCoordinator:
    def __init__(self, job, max_attempts=3, task_timeout=30):
        if task_timeout <= 0:
            raise ValueError("Task timeout must be positive")
        self.job = job.copy()
        self.queue = Task(max_attempts)
        self.queue.add_task(TileGenerator(self.job).generate_tiles())
        self.lock = Lock()
        self.task_timeout = task_timeout
        self.deadlines = {}
        self.events = EventRecorder("single_coordinator")
        self.job_terminal_recorded = False

    def expire_tasks(self):
        with self.lock:
            self._expire_tasks()

    def _expire_tasks(self):
        now = time.monotonic()
        for task_id, deadline in list(self.deadlines.items()):
            if now >= deadline:
                record = self.queue.tasks[task_id]
                worker_id = record["worker_id"]
                self.queue.retry_task(task_id)
                del self.deadlines[task_id]
                self.events.record("queue.command_applied", f"Task {task_id} timed out: {record['status']}.",
                                   protocol="single", command_type="EXPIRE_TASK", task_id=task_id,
                                   worker_id=worker_id, attempt=record["attempts"], task_status=record["status"], replay=False)
        self._record_terminal()

    def _record_terminal(self):
        if not self.job_terminal_recorded and self.queue.tasks and all(
            record["status"] in ("COMPLETED", "FAILED") for record in self.queue.tasks.values()
        ):
            self.job_terminal_recorded = True
            completed = sum(record["status"] == "COMPLETED" for record in self.queue.tasks.values())
            self.events.record("job.finished", f"Job finished: {completed} completed, {len(self.queue.tasks) - completed} failed.",
                               protocol="single", completed_count=completed, failed_count=len(self.queue.tasks) - completed)

    def get_status(self):
        with self.lock:
            self._expire_tasks()
            summary = {
                "PENDING": {"count": 0, "tasks": []},
                "RUNNING": {"count": 0, "tasks": []},
                "COMPLETED": {"count": 0, "tasks": []},
                "FAILED": {"count": 0, "tasks": []},
            }

            for task_id, record in self.queue.tasks.items():
                status = record["status"]
                summary[status]["count"] += 1
                summary[status]["tasks"].append(task_id)

            return summary

    def request_task(self, worker_id):
        with self.lock:
            self._expire_tasks()
            task = self.queue.get_worker_task(worker_id)
            status = "already_assigned"

            if task is None:
                if not self.queue.pending:
                    return {"task": None}
                task = self.queue.assign_task(worker_id)
                self.deadlines[task["task_id"]] = time.monotonic() + self.task_timeout
                status = "assigned"
                self.events.record("queue.command_applied", f"Assigned task {task['task_id']} to {worker_id}.",
                                   protocol="single", command_type="ASSIGN_TASK", task_id=task["task_id"],
                                   worker_id=worker_id, attempt=self.queue.tasks[task["task_id"]]["attempts"],
                                   task_status="RUNNING", replay=False)

            self.events.record("task.assignment_returned", f"Returning task {task['task_id']} to {worker_id}.",
                               task_id=task["task_id"], worker_id=worker_id, assignment_status=status)

            return {
                "status": status,
                "task": task,
                "job": self.job,
                "attempt": self.queue.tasks[task["task_id"]]["attempts"],
            }

    def retry_failed_task(self, task_id, attempt):
        with self.lock:
            changed = self.queue.retry_failed_task(task_id, attempt)
            record = self.queue.tasks[task_id]
            if changed:
                self.job_terminal_recorded = False
                self.events.record("queue.command_applied",
                                   f"Task {task_id} moved from DLQ to pending; {self.queue.max_attempts} new attempts allowed, next attempt {record['attempts'] + 1}.",
                                   protocol="single", command_type="RETRY_FAILED_TASK", task_id=task_id,
                                   attempt=attempt, task_status="PENDING", replay=False)
            return {"task_id": task_id, "status": "requeued" if changed else "already_requeued",
                    "attempt_limit": record["attempt_limit"]}

    def complete_task(self, task_id, worker_id, result, attempt):
        with self.lock:
            self._expire_tasks()
            record = self.queue.tasks.get(task_id)

            if record is None:
                raise TaskNotFoundError("Task not found")

            task = record["task"]
            expected_rows = task["row_end"] - task["row_start"]
            expected_cols = task["col_end"] - task["col_start"]

            if len(result) != expected_rows:
                raise InvalidResultError(f"Expected {expected_rows} rows")

            for row in result:
                if len(row) != expected_cols:
                    raise InvalidResultError(
                        f"Each row must contain {expected_cols} values"
                    )

            if record["attempts"] != attempt:
                return False
            accepted = self.queue.complete_task(task_id, worker_id, result)
            if accepted:
                self.deadlines.pop(task_id, None)
                self.events.record("queue.command_applied", f"Accepted completion of task {task_id} from {worker_id}.",
                                   protocol="single", command_type="COMPLETE_TASK", task_id=task_id,
                                   worker_id=worker_id, attempt=attempt, task_status="COMPLETED", replay=False)
                self._record_terminal()
            return accepted
