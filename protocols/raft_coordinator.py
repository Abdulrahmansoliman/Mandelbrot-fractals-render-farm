import asyncio
from copy import deepcopy

from coordinator.job import JobAlreadyExistsError, RenderJob
from task.task import Task
from tile_generator.tile_generator import TileGenerator


QUEUE_COMMANDS = ("CREATE_JOB", "SYNC_QUEUE", "ASSIGN_TASK", "COMPLETE_TASK", "EXPIRE_TASK")


class RaftCoordinator:
    def __init__(self, raft_node, max_attempts=3, commit_timeout=5):
        if not commit_timeout > 0:
            raise ValueError("Commit timeout must be positive")
        self.raft_node = raft_node
        self.commit_timeout = commit_timeout
        self.job = None
        self.queue = Task(max_attempts)
        self.applied_length = 0
        self.request_lock = asyncio.Lock()

    async def create_job(self, job):
        job = RenderJob.model_validate(job).model_dump(mode="json")
        command = {
            "type": "CREATE_JOB",
            "job": job,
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

        try:
            async with asyncio.timeout(self.commit_timeout):
                result = await node.broadcast_message(command, forwarded=True)
                log_length = result["log_length"]
                entry = {"msg": command, "term": result["term"]}

                while True:
                    if len(node.logs) < log_length or node.logs[log_length - 1] != entry:
                        raise RuntimeError("The submitted log entry was replaced")

                    if node.commit_length >= log_length:
                        self.apply_committed_entries()
                        return {**result, "committed": True}

                    if node.current_role != "Leader" or node.current_term != result["term"]:
                        raise RuntimeError(
                            "Leadership changed before commitment was confirmed; the command may still commit"
                        )

                    await asyncio.sleep(0.05)
        except TimeoutError as error:
            raise TimeoutError(
                "Timed out waiting for Raft commitment; the command may still commit"
            ) from error

    def apply_committed_entries(self):
        while self.applied_length < self.raft_node.commit_length:
            command = self.raft_node.logs[self.applied_length]["msg"]
            if isinstance(command, dict) and command.get("type") in QUEUE_COMMANDS:
                self.apply_command(command)
            self.applied_length += 1

    def apply_command(self, command):
        command_type = command["type"]

        if command_type == "CREATE_JOB":
            if self.job is not None:
                return
            job = RenderJob.model_validate(command["job"]).model_dump(mode="json")
            tiles = TileGenerator(job).generate_tiles()
            self.queue.add_task(tiles)
            self.job = job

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

        elif command_type == "COMPLETE_TASK":
            raise NotImplementedError("Validate the result and attempt, then apply the completion safely")

        elif command_type == "EXPIRE_TASK":
            raise NotImplementedError("Check the recorded attempt, then retry or fail that task")

        else:
            raise ValueError(f"Unknown command type: {command_type}")

    async def request_task(self, worker_id):
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("Worker ID must not be empty")

        async with self.request_lock:
            synchronized = await self._submit_command({"type": "SYNC_QUEUE"})
            node = self.raft_node
            if node.current_role != "Leader" or node.current_term != synchronized["term"]:
                raise RuntimeError("Leadership changed while preparing the task request; retry with the leader")

            task = self.queue.get_worker_task(worker_id)
            status = "already_assigned"
            if task is None:
                if not self.queue.pending:
                    return {"task": None}
                task = self.queue.peek_task()
                task_id = task["task_id"]
                attempt = self.queue.tasks[task_id]["attempts"] + 1
                await self._submit_command({
                    "type": "ASSIGN_TASK",
                    "task_id": task_id,
                    "worker_id": worker_id,
                    "attempt": attempt,
                })
                record = self.queue.tasks[task_id]
                if (
                    record["status"] != "RUNNING"
                    or record["worker_id"] != worker_id
                    or record["attempts"] != attempt
                ):
                    raise RuntimeError("The assignment was not applied; request a task again")
                status = "assigned"

            return {
                "status": status,
                "task": deepcopy(task),
                "job": deepcopy(self.job),
                "attempt": self.queue.tasks[task["task_id"]]["attempts"],
            }

    async def complete_task(self, task_id, worker_id, result, attempt):
        raise NotImplementedError("Build a COMPLETE_TASK command and submit it through Raft")

    async def expire_tasks(self):
        raise NotImplementedError("Only the leader proposes expiration commands for timed-out assignments")

    def get_status(self):
        summary = {
            status: {"count": 0, "tasks": []}
            for status in ("PENDING", "RUNNING", "COMPLETED", "FAILED")
        }
        for task_id, record in self.queue.tasks.items():
            status = record["status"]
            summary[status]["count"] += 1
            summary[status]["tasks"].append(task_id)
        return {
            "job": deepcopy(self.job),
            "applied_length": self.applied_length,
            "tasks": summary,
        }
