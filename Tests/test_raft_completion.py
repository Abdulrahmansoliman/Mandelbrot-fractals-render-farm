import asyncio
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, Mock, patch

from protocols.Raft.node import RaftNode
from protocols.raft_coordinator import RaftCoordinator
from task.errors import InvalidResultError, TaskNotFoundError
from Tests.test_raft_assignment import acknowledge, wait_for_log
from Tests.test_raft_commit import make_leader


PIXELS = [[0, None], [1, 2]]


async def make_queue(path, count=1, max_attempts=3):
    node = make_leader(path, [], count=count)
    coordinator = RaftCoordinator(node, max_attempts=max_attempts, task_timeout=10)
    node.on_commit = coordinator.apply_committed_entries

    async def replicate():
        if count > 1:
            await acknowledge(node)

    with patch.object(node, "replicate_to_followers", side_effect=replicate):
        await coordinator.create_job({"width": 2, "height": 2, "tile_size": 2, "max_iterations": 10})
        await coordinator.request_task("worker_1")
    return coordinator


async def test_completion_commit_and_replay():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        coordinator = await make_queue(path, count=3, max_attempts=2)
        node = coordinator.raft_node
        node.replicate_to_followers = AsyncMock()
        completion = asyncio.create_task(coordinator.complete_task(0, "worker_1", PIXELS, 1))
        try:
            await wait_for_log(node, 4)
            assert node.logs[-1]["msg"]["type"] == "SYNC_QUEUE"
            await acknowledge(node)
            await wait_for_log(node, 5)
            assert node.logs[-1]["msg"]["type"] == "COMPLETE_TASK"
            assert coordinator.queue.tasks[0]["status"] == "RUNNING"
            assert not completion.done()
            await acknowledge(node)
            assert await completion == {"accepted": True, "status": "completed"}
            expected = deepcopy(coordinator.queue.tasks)
            assert expected[0]["result"] == PIXELS
            assert "deadline" not in expected[0]
        finally:
            completion.cancel()
            await asyncio.gather(completion, return_exceptions=True)
            node.close()

        recovered_node = RaftNode("node_1", path, node.nodes)
        try:
            recovered = RaftCoordinator(recovered_node, max_attempts=99)
            recovered.apply_committed_entries()
            recovered.apply_committed_entries()
            assert recovered.queue.tasks == expected
            assert recovered.queue.max_attempts == 2
        finally:
            recovered_node.close()
    print("Completion waits for majority commitment; results and retry policy survive SQLite replay!")


async def test_duplicate_and_invalid_completions():
    with TemporaryDirectory() as directory:
        coordinator = await make_queue(Path(directory) / "node.sqlite")
        node = coordinator.raft_node
        try:
            assert (await coordinator.complete_task(0, "other_worker", PIXELS, 1))["accepted"] is False
            assert (await coordinator.complete_task(0, "worker_1", PIXELS, 2))["accepted"] is False
            for invalid in (None, [], [[0], [1]], [[True, 0], [0, 0]], [[0.5, 0], [0, 0]], [[10, 0], [0, 0]], [[-1, 0], [0, 0]]):
                try:
                    await coordinator.complete_task(0, "worker_1", invalid, 1)
                except InvalidResultError:
                    pass
                else:
                    raise AssertionError("Invalid pixels must not enter the completion log")
            try:
                await coordinator.complete_task(99, "worker_1", PIXELS, 1)
            except TaskNotFoundError:
                pass
            else:
                raise AssertionError("Unknown tasks must be rejected")
            assert not any(entry["msg"]["type"] == "COMPLETE_TASK" for entry in node.logs)

            results = await asyncio.gather(*(coordinator.complete_task(0, "worker_1", PIXELS, 1) for _ in range(3)))
            assert [result["status"] for result in results] == ["completed", "already_completed", "already_completed"]
            assert sum(entry["msg"]["type"] == "COMPLETE_TASK" for entry in node.logs) == 1
            try:
                await coordinator.complete_task(0, "worker_1", [[1, 1], [1, 1]], 1)
            except InvalidResultError:
                pass
            else:
                raise AssertionError("A duplicate identity cannot overwrite the accepted result")
            assert coordinator.queue.tasks[0]["result"] == PIXELS
            assert (await coordinator.get_job_status())["finished"] is True
            assert await coordinator.request_task("worker_2") == {"task": None, "finished": True, "failed_count": 0}
        finally:
            node.close()
    print("Duplicate completions are acknowledged once; wrong workers, attempts and invalid results are rejected!")


async def test_uncertain_completion_and_quorum_loss():
    with TemporaryDirectory() as directory:
        coordinator = await make_queue(Path(directory) / "node.sqlite", count=3)
        node = coordinator.raft_node
        coordinator.commit_timeout = 0.1
        try:
            async def replicate_sync_only():
                if node.logs[-1]["msg"]["type"] == "SYNC_QUEUE":
                    await acknowledge(node)

            with patch.object(node, "replicate_to_followers", side_effect=replicate_sync_only):
                try:
                    await coordinator.complete_task(0, "worker_1", PIXELS, 1)
                except TimeoutError:
                    pass
                else:
                    raise AssertionError("An uncommitted completion must not return success")
                assert coordinator.queue.tasks[0]["status"] == "RUNNING"
                assert (await coordinator.complete_task(0, "worker_1", PIXELS, 1))["status"] == "already_completed"
            assert sum(entry["msg"]["type"] == "COMPLETE_TASK" for entry in node.logs) == 1

            for operation in (coordinator.get_job_status, lambda: coordinator.complete_task(0, "worker_1", PIXELS, 1),
                              lambda: coordinator.request_task("worker_2")):
                try:
                    await operation()
                except TimeoutError:
                    pass
                else:
                    raise AssertionError("An isolated leader cannot confirm status or a repeated completion")
        finally:
            node.close()
    print("A timed-out completion can commit later; retries recover it, while a minority cannot confirm success!")


async def test_expiration_waits_for_commit():
    with TemporaryDirectory() as directory:
        coordinator = await make_queue(Path(directory) / "node.sqlite", count=3)
        node = coordinator.raft_node
        node.replicate_to_followers = AsyncMock()
        deadline = coordinator.queue.tasks[0]["deadline"]
        with patch("protocols.raft_coordinator.time.time", return_value=deadline + 1):
            expiration = asyncio.create_task(coordinator.expire_tasks())
            try:
                await wait_for_log(node, 4)
                await acknowledge(node)
                await wait_for_log(node, 5)
                assert node.logs[-1]["msg"]["type"] == "EXPIRE_TASK"
                assert coordinator.queue.tasks[0]["status"] == "RUNNING"
                assert not expiration.done()
                await acknowledge(node)
                await expiration
                assert coordinator.queue.tasks[0]["status"] == "PENDING"
                assert list(coordinator.queue.pending) == [0]
            finally:
                expiration.cancel()
                await asyncio.gather(expiration, return_exceptions=True)
                node.close()
    print("An elapsed deadline alone does not change the queue; expiration must commit first!")


async def test_deadlines_retries_and_failure():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        with patch("protocols.raft_coordinator.time.time", return_value=100):
            coordinator = await make_queue(path, max_attempts=2)
            assert (await coordinator.request_task("worker_1"))["deadline"] == 110
        node = coordinator.raft_node
        node.close()
        recovered_node = RaftNode("node_1", path, node.nodes)
        coordinator = RaftCoordinator(recovered_node, max_attempts=99)
        coordinator.apply_committed_entries()
        recovered_node.on_commit = coordinator.apply_committed_entries
        try:
            assert coordinator.queue.tasks[0]["deadline"] == 110
            with patch("protocols.raft_coordinator.time.time", return_value=120):
                await coordinator.expire_tasks()
                assert coordinator.queue.tasks[0]["status"] == "RUNNING"
                with patch.object(recovered_node.transport, "broadcast"):
                    await recovered_node.suspect()
                await recovered_node.receive_vote_response("node_1", recovered_node.current_term, True)
                assert recovered_node.current_role == "Leader"
                await coordinator.expire_tasks()
                assert coordinator.queue.tasks[0]["status"] == "PENDING"
                assert (await coordinator.complete_task(0, "worker_1", PIXELS, 1))["accepted"] is False
                assignment = await coordinator.request_task("worker_2")
                assert assignment["attempt"] == 2
                assert assignment["deadline"] == 150
                old_expiration = next(entry["msg"] for entry in recovered_node.logs if entry["msg"]["type"] == "EXPIRE_TASK")
                coordinator.apply_command(old_expiration)
                assert coordinator.queue.tasks[0]["status"] == "RUNNING"
                assert coordinator.queue.tasks[0]["worker_id"] == "worker_2"
                assert (await coordinator.complete_task(0, "worker_1", PIXELS, 1))["accepted"] is False
            with patch("protocols.raft_coordinator.time.time", return_value=151):
                await coordinator.expire_tasks()
                await coordinator.expire_tasks()
            assert coordinator.queue.tasks[0]["status"] == "FAILED"
            assert coordinator.queue.dead == [0]
            assert not coordinator.queue.pending
            assert (await coordinator.get_job_status())["finished"] is True
            assert await coordinator.request_task("worker_3") == {"task": None, "finished": True, "failed_count": 1}
            recovered_node.recover_crash()
            replay = RaftCoordinator(recovered_node)
            replay.apply_committed_entries()
            assert replay.queue.tasks == coordinator.queue.tasks
            assert replay.queue.dead == [0]
        finally:
            recovered_node.close()
    print("Deadlines survive restart, followers never expire locally, stale attempts cannot win, and the retry limit is durable!")


async def test_completion_wins_before_expiration_and_empty_job():
    with TemporaryDirectory() as directory:
        coordinator = await make_queue(Path(directory) / "node.sqlite")
        node = coordinator.raft_node
        try:
            with patch("protocols.raft_coordinator.time.time", return_value=coordinator.queue.tasks[0]["deadline"] + 1):
                assert (await coordinator.complete_task(0, "worker_1", PIXELS, 1))["accepted"]
                before = len(node.logs)
                await coordinator.expire_tasks()
                assert len(node.logs) == before
            assert coordinator.queue.tasks[0]["status"] == "COMPLETED"
        finally:
            node.close()
        empty_node = make_leader(Path(directory) / "empty.sqlite", [], count=1)
        try:
            assert (await RaftCoordinator(empty_node).get_job_status())["finished"] is False
        finally:
            empty_node.close()
    print("Committed completion wins over later expiration; waiting for a job is not the same as finishing it!")


async def test_replaced_uncommitted_completion():
    with TemporaryDirectory() as directory:
        coordinator = await make_queue(Path(directory) / "node.sqlite", count=3)
        node = coordinator.raft_node
        node.transport.send = Mock(return_value=True)
        completion = asyncio.create_task(coordinator.complete_task(0, "worker_1", PIXELS, 1))
        try:
            await wait_for_log(node, 4)
            await acknowledge(node)
            await wait_for_log(node, 5)
            with patch.object(node.transport, "send", return_value=True):
                await node.receive_log_request("node_2", 4, 4, 3, 5, [
                    {"msg": {"type": "SYNC_QUEUE"}, "term": 4},
                ])
            try:
                await completion
            except RuntimeError as error:
                assert "replaced" in str(error)
            else:
                raise AssertionError("An overwritten completion must not return success")
            assert coordinator.queue.tasks[0]["status"] == "RUNNING"
            with patch.object(node.transport, "broadcast"):
                await node.suspect()
            await node.receive_vote_response("node_2", node.current_term, True)

            async def replicate():
                await acknowledge(node)

            with patch.object(node, "replicate_to_followers", side_effect=replicate):
                assert (await coordinator.complete_task(0, "worker_1", PIXELS, 1))["accepted"] is True
            assert sum(entry["msg"]["type"] == "COMPLETE_TASK" for entry in node.logs) == 1
        finally:
            completion.cancel()
            await asyncio.gather(completion, return_exceptions=True)
            node.close()
    print("A leader change can replace an uncommitted completion; retrying safely submits the still-active result!")


async def test_legacy_assignment_recovery():
    with TemporaryDirectory() as directory:
        node = make_leader(Path(directory) / "node.sqlite", [
            {"term": 3, "msg": {"type": "CREATE_JOB", "job": {"width": 2, "height": 2}}},
            {"term": 3, "msg": {"type": "ASSIGN_TASK", "task_id": 0, "worker_id": "old_worker", "attempt": 1}},
        ], count=1)
        coordinator = RaftCoordinator(node)
        node.on_commit = coordinator.apply_committed_entries
        try:
            node.commit_log_entries()
            assert coordinator.queue.tasks[0]["status"] == "RUNNING"
            assert coordinator.queue.tasks[0]["deadline"] == 0
            await coordinator.expire_tasks()
            assert coordinator.queue.tasks[0]["status"] == "PENDING"
            assert node.logs[-1]["msg"]["type"] == "EXPIRE_TASK"
        finally:
            node.close()
    print("Older saved assignments without deadlines are recovered through Raft rather than left running forever!")


if __name__ == "__main__":
    asyncio.run(test_completion_commit_and_replay())
    asyncio.run(test_duplicate_and_invalid_completions())
    asyncio.run(test_uncertain_completion_and_quorum_loss())
    asyncio.run(test_expiration_waits_for_commit())
    asyncio.run(test_deadlines_retries_and_failure())
    asyncio.run(test_completion_wins_before_expiration_and_empty_job())
    asyncio.run(test_replaced_uncommitted_completion())
    asyncio.run(test_legacy_assignment_recovery())
