import asyncio
import unittest
from contextlib import AsyncExitStack, contextmanager
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import FastAPI

from dashboard.routes import install_dashboard
from protocols.Raft.server import create_app
from Tests.test_dlq_retry import ASGIClient, expire
from Tests.test_raft_completion import PIXELS


class CompletionIdempotencyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "node.sqlite"
        self.stack = AsyncExitStack()
        self.addAsyncCleanup(self.stack.aclose)
        await self.open_node()
        response = await self.client.post("/jobs", json={
            "width": 2, "height": 2, "tile_size": 2, "max_iterations": 10,
        })
        self.assertEqual(response.status_code, 200, response.text)
        assignment = await self.client.post("/tasks/request", json={"worker_id": "worker_1"})
        self.assertEqual(assignment.status_code, 200, assignment.text)
        self.payload = {
            "task_id": assignment.json()["task"]["task_id"],
            "worker_id": "worker_1", "attempt": assignment.json()["attempt"],
            "result": deepcopy(PIXELS),
        }

    async def open_node(self):
        self.app = create_app("node_1", self.path, {"node_1": "http://127.0.0.1:1"},
                              election_timeout=(60, 65), task_timeout=300)
        await self.stack.enter_async_context(self.app.router.lifespan_context(self.app))
        self.node = self.app.state.node
        self.coordinator = self.app.state.coordinator
        with patch.object(self.node.transport, "broadcast"):
            await self.node.suspect()
        await self.node.receive_vote_response("node_1", self.node.current_term, True)
        self.assertEqual(self.node.current_role, "Leader")
        self.client = ASGIClient(self.app)

    def queue_snapshot(self):
        queue = self.coordinator.queue
        return deepcopy((queue.tasks, list(queue.pending), queue.dead))

    def completion_commands(self):
        _, _, logs, committed = self.node.storage.load_state()
        return [entry["msg"] for entry in logs[:committed]
                if entry["msg"].get("type") == "COMPLETE_TASK"]

    async def complete(self, payload=None):
        return await self.client.post("/tasks/complete", json=self.payload if payload is None else payload)

    def assert_accepted(self, response, status):
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json(), {"accepted": True, "status": status})

    def assert_stale(self, response):
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json(), {"accepted": False, "reason": "stale_assignment"})

    async def test_identical_retry_returns_success_without_applying_twice(self):
        queue = self.coordinator.queue
        with patch.object(queue, "complete_task", wraps=queue.complete_task) as apply:
            self.assert_accepted(await self.complete(), "completed")
            completed = self.queue_snapshot()
            self.assert_accepted(await self.complete(), "already_completed")
            self.assertEqual(self.queue_snapshot(), completed)
            self.assertEqual(apply.call_count, 1)
        self.assertEqual(self.completion_commands(), [{"type": "COMPLETE_TASK", **self.payload}])
        self.assertEqual(self.coordinator.get_status()["tasks"]["COMPLETED"]["count"], 1)

    async def test_concurrent_identical_requests_apply_once(self):
        queue = self.coordinator.queue
        with patch.object(queue, "complete_task", wraps=queue.complete_task) as apply:
            responses = await asyncio.gather(*(self.complete() for _ in range(3)))
            for response in responses:
                self.assertEqual(response.status_code, 200, response.text)
                self.assertTrue(response.json()["accepted"])
            self.assertCountEqual([response.json()["status"] for response in responses],
                                  ["completed", "already_completed", "already_completed"])
            self.assertEqual(apply.call_count, 1)
        self.assertEqual(len(self.completion_commands()), 1)

    async def test_conflicting_result_and_wrong_worker_cannot_overwrite_completion(self):
        self.assert_accepted(await self.complete(), "completed")
        completed = self.queue_snapshot()
        conflicting = {**self.payload, "result": [[1, None], [1, 2]]}
        response = await self.complete(conflicting)
        self.assertEqual(response.status_code, 422, response.text)
        self.assertIn("different result", response.json()["detail"])
        self.assert_stale(await self.complete({**self.payload, "worker_id": "worker_2"}))
        self.assertEqual(self.queue_snapshot(), completed)
        self.assertEqual(len(self.completion_commands()), 1)
        self.assert_accepted(await self.complete(), "already_completed")

    async def test_old_attempt_rejected_before_and_after_new_attempt_completes(self):
        await expire(self.coordinator)
        response = await self.client.post("/tasks/request", json={"worker_id": "worker_1"})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["attempt"], 2)
        running = self.queue_snapshot()
        self.assert_stale(await self.complete())
        self.assertEqual(self.queue_snapshot(), running)
        self.assertEqual(self.completion_commands(), [])
        current = {**self.payload, "attempt": 2}
        self.assert_accepted(await self.complete(current), "completed")
        completed = self.queue_snapshot()
        self.assert_stale(await self.complete())
        self.assertEqual(self.queue_snapshot(), completed)
        self.assertEqual(self.completion_commands(), [{"type": "COMPLETE_TASK", **current}])
        self.assert_accepted(await self.complete(current), "already_completed")

    async def test_duplicate_after_sqlite_recovery_does_not_complete_again(self):
        self.assert_accepted(await self.complete(), "completed")
        completed = self.queue_snapshot()
        await self.stack.aclose()
        await self.open_node()
        self.assertEqual(self.queue_snapshot(), completed)
        queue = self.coordinator.queue
        with patch.object(queue, "complete_task", wraps=queue.complete_task) as apply:
            self.assert_accepted(await self.complete(), "already_completed")
            apply.assert_not_called()
        self.assertEqual(self.queue_snapshot(), completed)
        self.assertEqual(len(self.completion_commands()), 1)

    async def test_resend_endpoint_uses_saved_result_and_rejects_stale_selection(self):
        path = "/tasks/0/resend-completion"
        selection = {"job_id": self.coordinator.job_id, "attempt": 1}
        self.assertEqual((await self.client.post(path, json=selection)).status_code, 409)
        self.assert_accepted(await self.complete(), "completed")
        before = self.queue_snapshot()
        for invalid in ({**selection, "job_id": "old-job"}, {**selection, "attempt": 2}):
            self.assertEqual((await self.client.post(path, json=invalid)).status_code, 409)
        response = await self.client.post(path, json=selection)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json(), {
            "accepted": True, "status": "already_completed", "task_id": 0, "task_unchanged": True,
        })
        self.assertEqual(self.queue_snapshot(), before)
        self.assertEqual(len(self.completion_commands()), 1)
        self.node.current_role = "Follower"
        self.assertEqual((await self.client.post(path, json=selection)).status_code, 503)

    async def test_dashboard_resend_guards_and_leader_routing(self):
        manager = SimpleNamespace(run_id="run", running=True, mode="raft")

        @contextmanager
        def access():
            yield manager

        simulation = SimpleNamespace(access=access, events_root=self.path.parent, phase="running")
        app = FastAPI()
        install_dashboard(app, simulation)
        client = ASGIClient(app)
        path = "/dashboard/tasks/0/resend-completion"
        payload = {"run_id": "run", "job_id": "job", "attempt": 1}
        with patch("dashboard.routes.DashboardGateway") as gateway:
            self.assertEqual((await client.post(path, json={**payload, "run_id": "old"})).status_code, 409)
            simulation.phase = "paused"
            self.assertEqual((await client.post(path, json=payload)).status_code, 409)
            simulation.phase = "running"
            manager.mode = "single"
            self.assertEqual((await client.post(path, json=payload)).status_code, 409)
            gateway.assert_not_called()
            manager.mode = "raft"
            expected = {"accepted": True, "status": "already_completed", "task_unchanged": True, "task_id": 0}
            gateway.return_value.leader_request.return_value.json.return_value = expected
            response = await client.post(path, json=payload)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json(), expected)
            gateway.return_value.leader_request.assert_called_once_with(
                "POST", "/tasks/0/resend-completion", json={"job_id": "job", "attempt": 1})


if __name__ == "__main__":
    unittest.main(verbosity=2)
