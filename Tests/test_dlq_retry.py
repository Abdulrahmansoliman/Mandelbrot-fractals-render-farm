import asyncio
import json
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import requests
from fastapi import FastAPI

from coordinator.job import RenderJob
from coordinator.server import create_app as single_app
from dashboard.routes import install_dashboard
from protocols.Raft.node import RaftNode
from protocols.Raft.server import create_app
from protocols.raft_coordinator import RaftCoordinator
from protocols.single_coordinator import SingleCoordinator
from task.errors import TaskRetryConflictError
from task.task import Task
from Tests.test_raft_assignment import acknowledge, wait_for_log
from Tests.test_raft_completion import PIXELS, make_queue
from Tests.test_statistics import event
from statistics_lab.events import EventStatistics


class ASGIClient:
    def __init__(self, app):
        self.app = app

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def post(self, path, json):
        return await self.request("POST", path, json)

    async def get(self, path):
        return await self.request("GET", path)

    async def request(self, method, path, payload=None):
        messages = []
        async def receive():
            return {"type": "http.request", "body": json.dumps(payload).encode() if payload else b"", "more_body": False}
        async def send(message):
            messages.append(message)
        await self.app({"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": method,
                        "scheme": "http", "path": path, "raw_path": path.encode(), "query_string": b"",
                        "root_path": "", "headers": [(b"content-type", b"application/json")],
                        "server": ("test", 80), "client": ("test", 1)}, receive, send)
        response = requests.Response()
        response.status_code = next(message["status"] for message in messages if message["type"] == "http.response.start")
        response._content = b"".join(message.get("body", b"") for message in messages if message["type"] == "http.response.body")
        return response


async def expire(coordinator):
    deadline = coordinator.queue.tasks[0]["deadline"]
    with patch("protocols.raft_coordinator.time.time", return_value=deadline + 1):
        await coordinator.expire_tasks()


class DlqRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_budget_duplicate_retry_and_obsolete_results(self):
        with TemporaryDirectory() as directory:
            coordinator = await make_queue(Path(directory) / "node.sqlite", max_attempts=2)
            node = coordinator.raft_node
            try:
                await expire(coordinator)
                self.assertEqual((await coordinator.request_task("worker_1"))["attempt"], 2)
                await expire(coordinator)
                self.assertEqual(coordinator.queue.dead, [0])
                self.assertTrue(coordinator.job_terminal_recorded)
                result = await coordinator.retry_failed_task(0, coordinator.job_id, 2)
                self.assertEqual(result["attempt_limit"], 4)
                self.assertEqual(list(coordinator.queue.pending), [0])
                self.assertEqual(coordinator.queue.dead, [])
                self.assertFalse(coordinator.job_terminal_recorded)
                for _ in range(2):
                    result = await coordinator.retry_failed_task(0, coordinator.job_id, 2)
                    self.assertEqual(result["status"], "already_requeued")
                self.assertEqual(list(coordinator.queue.pending), [0])
                self.assertEqual(sum(entry["msg"]["type"] == "RETRY_FAILED_TASK" for entry in node.logs), 1)
                assignment = await coordinator.request_task("worker_1")
                self.assertEqual(assignment["attempt"], 3)
                self.assertFalse((await coordinator.complete_task(0, "worker_1", PIXELS, 2))["accepted"])
                await expire(coordinator)
                self.assertEqual(coordinator.queue.tasks[0]["status"], "PENDING")
                self.assertEqual((await coordinator.request_task("worker_1"))["attempt"], 4)
                await expire(coordinator)
                self.assertEqual(coordinator.queue.dead, [0])
                await coordinator.retry_failed_task(0, coordinator.job_id, 2)
                self.assertEqual(coordinator.queue.dead, [0], "A delayed retry cannot reopen a later failure")
                await coordinator.retry_failed_task(0, coordinator.job_id, 4)
                with self.assertRaises(TaskRetryConflictError):
                    await coordinator.retry_failed_task(0, coordinator.job_id, 2)
                self.assertEqual((await coordinator.request_task("worker_1"))["attempt"], 5)
                self.assertTrue((await coordinator.complete_task(0, "worker_1", PIXELS, 5))["accepted"])
                with self.assertRaises(TaskRetryConflictError):
                    await coordinator.retry_failed_task(0, coordinator.job_id, 5)
                self.assertTrue((await coordinator.get_image()).startswith(b"\x89PNG"))
            finally:
                node.close()

    async def test_commit_boundary_and_sqlite_replay(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "node.sqlite"
            coordinator = await make_queue(path, count=3, max_attempts=1)
            node = coordinator.raft_node
            async def replicate():
                await acknowledge(node)
            with patch.object(node, "replicate_to_followers", side_effect=replicate):
                await expire(coordinator)
            length = len(node.logs)
            retry = asyncio.create_task(coordinator.retry_failed_task(0, coordinator.job_id, 1))
            try:
                await wait_for_log(node, length + 1)
                await acknowledge(node)
                await wait_for_log(node, length + 2)
                self.assertEqual(node.logs[-1]["msg"]["type"], "RETRY_FAILED_TASK")
                self.assertFalse(retry.done())
                self.assertEqual(coordinator.queue.dead, [0])
                self.assertEqual(list(coordinator.queue.pending), [])
                replica_node = RaftNode("node_2", Path(directory) / "replica.sqlite", node.nodes)
                try:
                    replica_node.storage.save_state(node.current_term, None, node.logs, node.commit_length)
                    replica_node.recover_crash()
                    replica = RaftCoordinator(replica_node)
                    replica.apply_committed_entries(replay=True)
                    self.assertEqual(replica.queue.dead, [0], "An uncommitted retry cannot revive the task")
                    await acknowledge(node)
                    self.assertEqual((await retry)["status"], "requeued")
                    replica_node.storage.save_state(node.current_term, None, node.logs, node.commit_length)
                    replica_node.recover_crash()
                    replica.apply_committed_entries(replay=True)
                    self.assertEqual(replica.queue.tasks, coordinator.queue.tasks)
                    self.assertEqual(replica.queue.dead, [])
                finally:
                    replica_node.close()
                expected = deepcopy(coordinator.queue.tasks)
            finally:
                retry.cancel()
                await asyncio.gather(retry, return_exceptions=True)
                node.close()
            recovered_node = RaftNode("node_1", path, node.nodes)
            try:
                recovered = RaftCoordinator(recovered_node, max_attempts=99)
                recovered.apply_committed_entries(replay=True)
                recovered.apply_committed_entries(replay=True)
                self.assertEqual(recovered.queue.tasks, expected)
                self.assertEqual(list(recovered.queue.pending), [0])
                self.assertEqual(recovered.queue.max_attempts, 1)
                self.assertFalse(recovered.job_terminal_recorded)
                self.assertFalse(recovered.queue.dead)
            finally:
                recovered_node.close()

    async def test_partition_and_follower_cannot_retry(self):
        with TemporaryDirectory() as directory:
            coordinator = await make_queue(Path(directory) / "node.sqlite", count=3, max_attempts=1)
            node = coordinator.raft_node
            async def replicate():
                await acknowledge(node)
            try:
                with patch.object(node, "replicate_to_followers", side_effect=replicate):
                    await expire(coordinator)
                coordinator.commit_timeout = 0.1
                with self.assertRaises(TimeoutError):
                    await coordinator.retry_failed_task(0, coordinator.job_id, 1)
                self.assertEqual(coordinator.queue.dead, [0])
                node.current_role = "Follower"
                with self.assertRaises(ValueError):
                    await coordinator.retry_failed_task(0, coordinator.job_id, 1)
                self.assertEqual(coordinator.queue.dead, [0])
            finally:
                node.close()

    async def test_http_validation_and_single_coordinator(self):
        job = RenderJob(width=2, height=2, tile_size=2, max_iterations=10).model_dump(mode="json")
        with TemporaryDirectory() as directory:
            for mode in ("raft", "single"):
                if mode == "raft":
                    app = create_app("node_1", Path(directory) / "node.sqlite", {"node_1": "http://127.0.0.1:1"},
                                     election_timeout=(60, 65), max_attempts=1)
                else:
                    app = single_app(SingleCoordinator(job, max_attempts=1))
                async with app.router.lifespan_context(app):
                    coordinator = app.state.coordinator
                    if mode == "raft":
                        with patch.object(app.state.node.transport, "broadcast"):
                            await app.state.node.suspect()
                        await app.state.node.receive_vote_response("node_1", app.state.node.current_term, True)
                        await coordinator.create_job(job)
                        await coordinator.request_task("worker_1")
                        await expire(coordinator)
                        job_id = coordinator.job_id
                    else:
                        coordinator.request_task("worker_1")
                        coordinator.deadlines[0] = 0
                        coordinator.expire_tasks()
                        job_id = app.state.preview_job_id
                    async with ASGIClient(app) as client:
                        payload = {"job_id": job_id, "attempt": 1}
                        self.assertEqual((await client.post("/tasks/0/retry", json={**payload, "job_id": "old"})).status_code, 409)
                        self.assertEqual((await client.post("/tasks/0/retry", json={**payload, "attempt": 2})).status_code, 409)
                        self.assertEqual((await client.post("/tasks/99/retry", json=payload)).status_code, 404)
                        self.assertEqual((await client.post("/tasks/0/retry", json={**payload, "attempt": True})).status_code, 422)
                        response = await client.post("/tasks/0/retry", json=payload)
                        self.assertEqual(response.status_code, 200, response.text)
                        self.assertEqual(response.json()["attempt_limit"], 2)
                        response = await client.post("/tasks/0/retry", json=payload)
                        self.assertEqual(response.json()["status"], "already_requeued")
                        snapshot = (await client.get("/dashboard/snapshot")).json()
                        self.assertEqual(snapshot["tasks"][0]["attempt_limit"], 2)
                        if mode == "raft":
                            app.state.node.current_role = "Follower"
                            self.assertEqual((await client.post("/tasks/0/retry", json=payload)).status_code, 503)
                        else:
                            self.assertEqual(coordinator.request_task("worker_1")["attempt"], 2)
                            self.assertFalse(coordinator.complete_task(0, "worker_1", PIXELS, 1))
                            self.assertTrue(coordinator.complete_task(0, "worker_1", PIXELS, 2))

    async def test_dashboard_run_guard_and_leader_routing(self):
        from contextlib import contextmanager
        manager = SimpleNamespace(run_id="new", running=True)
        @contextmanager
        def access():
            yield manager
        with TemporaryDirectory() as directory:
            simulation = SimpleNamespace(access=access, events_root=Path(directory), phase="running")
            app = FastAPI()
            install_dashboard(app, simulation)
            with patch("dashboard.routes.DashboardGateway") as gateway:
                gateway.return_value.leader_request.return_value.json.return_value = {"status": "requeued"}
                async with ASGIClient(app) as client:
                    payload = {"run_id": "old", "job_id": "job", "attempt": 3}
                    self.assertEqual((await client.post("/dashboard/tasks/0/retry", json=payload)).status_code, 409)
                    gateway.assert_not_called()
                    payload["run_id"] = "new"
                    manager.running = False
                    self.assertEqual((await client.post("/dashboard/tasks/0/retry", json=payload)).status_code, 409)
                    manager.running = True
                    self.assertEqual((await client.post("/dashboard/tasks/0/retry", json=payload)).status_code, 200)
                    gateway.return_value.leader_request.assert_called_once_with(
                        "POST", "/tasks/0/retry", json={"job_id": "job", "attempt": 3})


class RetrySummaryTests(unittest.TestCase):
    def test_only_selected_failed_task_returns_to_pending(self):
        queue = Task(1)
        queue.add_task([{"task_id": index} for index in range(3)])
        queue.assign_task("worker_1")
        queue.complete_task(0, "worker_1", [[5]])
        queue.assign_task("worker_1")
        queue.retry_task(1)
        queue.assign_task("worker_1")
        queue.retry_task(2)
        completed = deepcopy(queue.tasks[0])
        queue.retry_failed_task(1, 1)
        self.assertEqual(list(queue.pending), [1])
        self.assertEqual(queue.dead, [2])
        self.assertEqual(queue.tasks[0], completed)
        self.assertEqual(queue.tasks[2]["status"], "FAILED")

    def test_summary_reopens_and_ignores_late_replica_completion(self):
        statistics = EventStatistics()
        statistics.add(event("job.finished", 1, job_id="job", log_index=5, failed_count=1, completed_count=0))
        statistics.add(event("queue.command_applied", 2, command_type="RETRY_FAILED_TASK", job_id="job",
                             log_index=6, entry_term=1, task_id=0, attempt=3))
        statistics.add(event("job.finished", 3, node_id="node_2", job_id="job", log_index=5, failed_count=1))
        self.assertIsNone(statistics.result()["failed_tiles"])
        self.assertEqual(statistics.result()["outcome"], "In progress after DLQ retry")
        statistics.add(event("job.finished", 4, job_id="job", log_index=8, failed_count=0, completed_count=1))
        self.assertEqual(statistics.result()["outcome"], "All tiles completed")
        self.assertEqual(statistics.result()["completed_tiles"], 1)
        self.assertTrue(any("queue.command_applied" == row["event_type"] for row in statistics.result()["highlights"]))


if __name__ == "__main__":
    unittest.main()
