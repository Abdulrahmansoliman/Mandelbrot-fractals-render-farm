import asyncio
import math
import time
from copy import deepcopy

from coordinator.job import ImageNotReadyError, JobAlreadyExistsError, JobNotFoundError, RenderJob
from renderer.image_assembler import ImageAssembler
from task.errors import InvalidResultError, TaskNotFoundError, TaskRetryConflictError
from task.task import Task
from tile_generator.tile_generator import TileGenerator


QUEUE_COMMANDS = ("CREATE_JOB", "SYNC_QUEUE", "ASSIGN_TASK", "COMPLETE_TASK", "EXPIRE_TASK", "RETRY_FAILED_TASK")


class RaftCoordinator:
    def __init__(self, raft_node, max_attempts=3, commit_timeout=5, task_timeout=30):
        if not math.isfinite(commit_timeout) or commit_timeout <= 0:
            raise ValueError("Commit timeout must be positive")
        if not math.isfinite(task_timeout) or task_timeout <= 0:
            raise ValueError("Task timeout must be positive")
        if type(max_attempts) is not int or max_attempts < 1:
            raise ValueError("Maximum attempts must be a positive integer")
        self.raft_node = raft_node
        self.commit_timeout = commit_timeout
        self.task_timeout = task_timeout
        self.job = None
        self.job_id = None
        self.job_terminal_recorded = False
        self.queue = Task(max_attempts)
        self.applied_length = 0
        self.request_lock = asyncio.Lock()

    async def create_job(self, job):
        job = RenderJob.model_validate(job).model_dump(mode="json")
        command = {
            "type": "CREATE_JOB",
            "job": job,
            "max_attempts": self.queue.max_attempts,
        }
        result = await self.submit_command(command)
        if self.job != job:
            raise JobAlreadyExistsError("A different job already exists; this version supports one job per cluster")
        return result

    async def submit_command(self, command):
        command = deepcopy(command)
        async with self.request_lock:
            return await self._submit_command(command)

    async def _submit_command(self, command):
        node = self.raft_node
        if node.current_role != "Leader":
            raise ValueError("Only the leader can submit commands")
        node.events.record("command.submission_started", f"Submitting {command['type']} through Raft.", level="DEBUG",
                           command_type=command["type"], task_id=command.get("task_id"), attempt=command.get("attempt"))

        try:
            async with asyncio.timeout(self.commit_timeout):
                result = await node.broadcast_message(command, forwarded=True)
                required_commit_length = result["log_length"]
                entry_index = required_commit_length - 1
                submitted_term = result["term"]
                submitted_entry = {"msg": command, "term": submitted_term}

                while True:
                    if len(node.logs) < required_commit_length:
                        raise RuntimeError("The submitted log entry was replaced")
                    if node.logs[entry_index] != submitted_entry:
                        raise RuntimeError("The submitted log entry was replaced")

                    if node.commit_length >= required_commit_length:
                        self.apply_committed_entries()
                        response = result.copy()
                        response["committed"] = True
                        return response

                    if node.current_role != "Leader" or node.current_term != submitted_term:
                        raise RuntimeError(
                            "Leadership changed before commitment was confirmed; the command may still commit"
                        )

                    await asyncio.sleep(0.05)
        except TimeoutError as error:
            node.events.record("command.commit_timeout", f"Commitment of {command['type']} is still uncertain after the timeout.",
                               level="WARNING", command_type=command["type"], task_id=command.get("task_id"))
            raise TimeoutError(
                "Timed out waiting for Raft commitment; the command may still commit"
            ) from error

    def apply_committed_entries(self, replay=False):
        while self.applied_length < self.raft_node.commit_length:
            entry = self.raft_node.logs[self.applied_length]
            command = entry["msg"]
            if isinstance(command, dict) and command.get("type") in QUEUE_COMMANDS:
                self.apply_command(command, replay=replay, log_index=self.applied_length, entry_term=entry["term"])
            self.applied_length += 1

    def apply_command(self, command, replay=False, log_index=None, entry_term=None):
        command_type = command["type"]

        if command_type == "CREATE_JOB":
            if self.job is not None:
                return
            job = RenderJob.model_validate(command["job"]).model_dump(mode="json")
            tiles = TileGenerator(job).generate_tiles()
            self.queue.add_task(tiles)
            self.queue.max_attempts = command.get("max_attempts", 3)
            self.job = job
            self.job_id = f"{entry_term}:{log_index}"

        elif command_type == "SYNC_QUEUE":
            return

        elif command_type == "ASSIGN_TASK":
            task_id = command["task_id"]
            worker_id = command["worker_id"]
            record = self.queue.tasks.get(task_id)
            if record is None or record["status"] != "PENDING":
                return
            if command["attempt"] != record["attempts"] + 1:
                return
            if self.queue.get_worker_task(worker_id) is not None:
                return
            if not self.queue.pending or self.queue.pending[0] != task_id:
                return
            self.queue.assign_task(worker_id)
            record["deadline"] = command.get("deadline", 0)

        elif command_type == "COMPLETE_TASK":
            record = self.queue.tasks.get(command["task_id"])
            if not self._matches_assignment(record, command["worker_id"], command["attempt"]):
                return
            self._validate_result(record["task"], command["result"])
            self.queue.complete_task(command["task_id"], command["worker_id"], deepcopy(command["result"]))
            record["completed_by"] = command["worker_id"]
            record.pop("deadline", None)

        elif command_type == "EXPIRE_TASK":
            record = self.queue.tasks.get(command["task_id"])
            if not self._matches_assignment(record, command["worker_id"], command["attempt"]):
                return
            if record.get("deadline", 0) != command["deadline"]:
                return
            self.queue.retry_task(command["task_id"])
            record.pop("deadline", None)

        elif command_type == "RETRY_FAILED_TASK":
            if command["job_id"] != self.job_id:
                return
            try:
                changed = self.queue.retry_failed_task(command["task_id"], command["attempt"])
            except (TaskNotFoundError, TaskRetryConflictError):
                return
            if not changed:
                return
            self.job_terminal_recorded = False

        else:
            raise ValueError(f"Unknown command type: {command_type}")

        if command_type == "CREATE_JOB":
            detail = f"CREATE_JOB -> {len(self.queue.tasks)} pending tasks"
        elif command_type == "RETRY_FAILED_TASK":
            record = self.queue.tasks[command["task_id"]]
            detail = (f"Task {command['task_id']} moved from DLQ to pending; "
                      f"{self.queue.max_attempts} new attempts allowed, next attempt {record['attempts'] + 1}")
        else:
            record = self.queue.tasks[command["task_id"]]
            detail = (
                f"{command_type}: task {command['task_id']}, worker {command['worker_id']}, "
                f"attempt {command['attempt']} -> {record['status']}"
            )
        action = "Restored" if replay else "Applied committed command"
        self.raft_node.events.record("queue.command_applied", f"{action}: {detail}.", level="DEBUG" if replay else "INFO",
                                     command_type=command_type, job_id=self.job_id, log_index=log_index,
                                     entry_term=entry_term, term=self.raft_node.current_term,
                                     task_id=command.get("task_id"), worker_id=command.get("worker_id"),
                                     attempt=command.get("attempt"), replay=replay,
                                     role=self.raft_node.current_role,
                                     job=self.job if command_type == "CREATE_JOB" else None,
                                     task_status=None if command_type == "CREATE_JOB" else record["status"])
        if not self.job_terminal_recorded and self.queue.tasks and all(
            record["status"] in ("COMPLETED", "FAILED") for record in self.queue.tasks.values()
        ):
            self.job_terminal_recorded = True
            failed = sum(record["status"] == "FAILED" for record in self.queue.tasks.values())
            self.raft_node.events.record("job.finished", f"Job finished: {len(self.queue.tasks) - failed} completed, {failed} failed.",
                                         level="DEBUG" if replay else "INFO", job_id=self.job_id, replay=replay,
                                         role=self.raft_node.current_role, failed_count=failed,
                                         completed_count=len(self.queue.tasks) - failed, log_index=log_index)

    async def request_task(self, worker_id):
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("Worker ID must not be empty")

        async with self.request_lock:
            await self._sync_queue()

            task = self.queue.get_worker_task(worker_id)
            status = "already_assigned"
            if task is None:
                if not self.queue.pending:
                    summary = self.get_status()
                    return {
                        "task": None,
                        "finished": self.job is not None and summary["tasks"]["RUNNING"]["count"] == 0,
                        "failed_count": summary["tasks"]["FAILED"]["count"],
                    }
                task = self.queue.peek_task()
                task_id = task["task_id"]
                attempt = self.queue.tasks[task_id]["attempts"] + 1
                command = {
                    "type": "ASSIGN_TASK",
                    "task_id": task_id,
                    "worker_id": worker_id,
                    "attempt": attempt,
                    "deadline": time.time() + self.task_timeout,
                }
                await self._submit_command(command)
                record = self.queue.tasks[task_id]
                if not self._matches_assignment(record, worker_id, attempt):
                    raise RuntimeError("The assignment was not applied; request a task again")
                status = "assigned"

            record = self.queue.tasks[task["task_id"]]
            self.raft_node.events.record("task.assignment_returned", f"Returning task {task['task_id']} to {worker_id}, attempt {record['attempts']}.",
                                         job_id=self.job_id, task_id=task["task_id"], worker_id=worker_id,
                                         attempt=record["attempts"], assignment_status=status)
            return {
                "status": status,
                "task": deepcopy(task),
                "job": deepcopy(self.job),
                "attempt": record["attempts"],
                "deadline": record["deadline"],
            }

    async def complete_task(self, task_id, worker_id, result, attempt):
        result = deepcopy(result)
        async with self.request_lock:
            await self._sync_queue()
            record = self.queue.tasks.get(task_id)
            if record is None:
                raise TaskNotFoundError("Task not found")

            if (
                record["status"] == "COMPLETED"
                and record.get("completed_by") == worker_id
                and record["attempts"] == attempt
            ):
                self._validate_result(record["task"], result)
                if record["result"] != result:
                    raise InvalidResultError("This attempt already completed with a different result")
                self.raft_node.events.record("task.completion_duplicate", f"Task {task_id}, attempt {attempt}, was already completed; confirming the retry.",
                                             job_id=self.job_id, task_id=task_id, worker_id=worker_id, attempt=attempt)
                return {"accepted": True, "status": "already_completed"}

            if not self._matches_assignment(record, worker_id, attempt):
                self.raft_node.events.record("task.completion_rejected", f"Rejected obsolete assignment for task {task_id}, attempt {attempt}.",
                                             job_id=self.job_id, task_id=task_id, worker_id=worker_id, attempt=attempt,
                                             reason="stale_assignment")
                return {"accepted": False, "reason": "stale_assignment"}

            self._validate_result(record["task"], result)
            command = {
                "type": "COMPLETE_TASK",
                "task_id": task_id,
                "worker_id": worker_id,
                "attempt": attempt,
                "result": result,
            }
            await self._submit_command(command)
            if (
                record["status"] == "COMPLETED"
                and record.get("completed_by") == worker_id
                and record["attempts"] == attempt
                and record["result"] == result
            ):
                return {"accepted": True, "status": "completed"}
            return {"accepted": False, "reason": "stale_assignment"}

    async def resend_completion(self, task_id, job_id, attempt):
        if job_id != self.job_id:
            raise TaskRetryConflictError("The job changed; refresh before resending a completion")
        record = self.queue.tasks.get(task_id)
        if record is None:
            raise TaskNotFoundError("Task not found")
        if record["status"] != "COMPLETED" or record["attempts"] != attempt or not record.get("completed_by"):
            raise TaskRetryConflictError("Only the recorded completed attempt can be resent")
        before = deepcopy(record)
        response = await self.complete_task(task_id, before["completed_by"], before["result"], attempt)
        return {**response, "task_id": task_id, "task_unchanged": self.queue.tasks[task_id] == before}

    async def retry_failed_task(self, task_id, job_id, attempt):
        async with self.request_lock:
            await self._sync_queue()
            if job_id != self.job_id:
                raise TaskRetryConflictError("The job changed; refresh before retrying a failed task")
            changed = self.queue.check_failed_retry(task_id, attempt)
            if changed:
                await self._submit_command({
                    "type": "RETRY_FAILED_TASK", "task_id": task_id,
                    "job_id": job_id, "attempt": attempt,
                })
            record = self.queue.tasks[task_id]
            if record.get("last_retried_attempt") != attempt:
                raise TaskRetryConflictError("The failed task changed before retrying; refresh its state")
            return {"task_id": task_id, "status": "requeued" if changed else "already_requeued",
                    "attempt_limit": record["attempt_limit"]}

    async def expire_tasks(self):
        if self.raft_node.current_role != "Leader":
            return
        has_expired_task = False
        for record in self.queue.tasks.values():
            if record["status"] == "RUNNING" and record.get("deadline", 0) <= time.time():
                has_expired_task = True
                break
        if not has_expired_task:
            return
        async with self.request_lock:
            await self._sync_queue()
            now = time.time()
            for task_id, record in self.queue.tasks.items():
                if record["status"] != "RUNNING" or record.get("deadline", 0) > now:
                    continue
                command = {
                    "type": "EXPIRE_TASK",
                    "task_id": task_id,
                    "worker_id": record["worker_id"],
                    "attempt": record["attempts"],
                    "deadline": record.get("deadline", 0),
                }
                await self._submit_command(command)

    async def _sync_queue(self):
        synchronized = await self._submit_command({"type": "SYNC_QUEUE"})
        node = self.raft_node
        if node.current_role != "Leader" or node.current_term != synchronized["term"]:
            raise RuntimeError("Leadership changed while synchronizing the queue; retry with the leader")

    def _matches_assignment(self, record, worker_id, attempt):
        if record is None:
            return False
        if record["status"] != "RUNNING":
            return False
        if record["worker_id"] != worker_id:
            return False
        if record["attempts"] != attempt:
            return False
        return True

    def _validate_result(self, task, result):
        rows = task["row_end"] - task["row_start"]
        cols = task["col_end"] - task["col_start"]
        if not isinstance(result, list) or len(result) != rows:
            raise InvalidResultError(f"Expected {rows} rows")
        for row in result:
            if not isinstance(row, list) or len(row) != cols:
                raise InvalidResultError(f"Each row must contain {cols} values")
            for value in row:
                if value is None:
                    continue
                if type(value) is not int:
                    raise InvalidResultError("Pixels must be null or integer iteration counts below max_iterations")
                if value < 0 or value >= self.job["max_iterations"]:
                    raise InvalidResultError("Pixels must be null or integer iteration counts below max_iterations")

    async def get_job_status(self):
        async with self.request_lock:
            await self._sync_queue()
            status = self.get_status()
            status["finished"] = (
                self.job is not None
                and status["tasks"]["PENDING"]["count"] == 0
                and status["tasks"]["RUNNING"]["count"] == 0
            )
            return status

    async def get_image(self):
        async with self.request_lock:
            await self._sync_queue()
            if self.job is None:
                raise JobNotFoundError("No job exists")

            records = list(self.queue.tasks.values())
            if any(record["status"] == "FAILED" for record in records):
                raise ImageNotReadyError("The image is unavailable because one or more tasks failed")

            tile_size = self.job["tile_size"]
            columns = (self.job["width"] + tile_size - 1) // tile_size
            rows = (self.job["height"] + tile_size - 1) // tile_size
            if len(records) != rows * columns or any(record["status"] != "COMPLETED" for record in records):
                raise ImageNotReadyError("The image is not ready; every tile must be completed")

            job = deepcopy(self.job)
            records = deepcopy(records)

        assembler = ImageAssembler(job)
        return await asyncio.to_thread(assembler.to_png, records)

    def get_status(self):
        summary = {}
        for status in ("PENDING", "RUNNING", "COMPLETED", "FAILED"):
            summary[status] = {"count": 0, "tasks": []}
        for task_id, record in self.queue.tasks.items():
            status = record["status"]
            summary[status]["count"] += 1
            summary[status]["tasks"].append(task_id)
        return {
            "job": deepcopy(self.job),
            "applied_length": self.applied_length,
            "tasks": summary,
        }
