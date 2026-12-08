import asyncio
import time
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from protocols.Raft.node import RaftNode
from protocols.raft_coordinator import RaftCoordinator
from Tests.test_raft_commit import make_leader
from Tests.test_raft_coordinator import make_job


def make_coordinator(path, count=3):
    entry = {"msg": {"type": "CREATE_JOB", "job": make_job()}, "term": 3}
    node = make_leader(path, [entry], count=count)
    if count > 1:
        node.acked_length["node_2"] = 1
    node.commit_log_entries()
    coordinator = RaftCoordinator(node)
    coordinator.apply_committed_entries()
    node.on_commit = coordinator.apply_committed_entries
    return coordinator


async def wait_for_log(node, length):
    async with asyncio.timeout(3):
        while len(node.logs) < length:
            await asyncio.sleep(0.01)


async def acknowledge(node):
    await node.receive_log_response("node_2", node.current_term, len(node.logs), True, 0)


async def test_assignment_waits_for_commit_and_recovers():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        coordinator = make_coordinator(path)
        node = coordinator.raft_node
        request = asyncio.create_task(coordinator.request_task("worker_1"))
        try:
            await wait_for_log(node, 2)
            assert node.logs[-1]["msg"] == {"type": "SYNC_QUEUE"}
            assert not request.done()
            assert list(coordinator.queue.pending) == [0, 1]

            await acknowledge(node)
            await wait_for_log(node, 3)
            command = node.logs[-1]["msg"].copy()
            assert time.time() < command.pop("deadline") <= time.time() + coordinator.task_timeout
            assert command == {
                "type": "ASSIGN_TASK", "task_id": 0, "worker_id": "worker_1", "attempt": 1,
            }
            assert node.commit_length == 2
            assert not request.done()
            assert coordinator.queue.tasks[0]["status"] == "PENDING"
            assert coordinator.queue.tasks[0]["attempts"] == 0
            assert list(coordinator.queue.pending) == [0, 1]

            await acknowledge(node)
            result = await asyncio.wait_for(request, timeout=3)
            assert result["status"] == "assigned"
            assert result["task"]["task_id"] == 0
            assert result["job"] == make_job()
            assert result["attempt"] == 1
            assert list(coordinator.queue.pending) == [1]
            assert coordinator.queue.tasks[0]["worker_id"] == "worker_1"
            assert node.storage.load_state()[3] == 3
            expected_tasks = deepcopy(coordinator.queue.tasks)
        finally:
            request.cancel()
            await asyncio.gather(request, return_exceptions=True)
            node.close()

        recovered_node = RaftNode("node_1", path, node.nodes)
        try:
            recovered = RaftCoordinator(recovered_node)
            recovered.apply_committed_entries()
            recovered.apply_committed_entries()
            assert recovered.queue.tasks == expected_tasks
            assert list(recovered.queue.pending) == [1]
            assert recovered.applied_length == 3
        finally:
            recovered_node.close()
    print("Assignments wait for commitment, and SQLite replay restores the worker and attempt!")


async def test_concurrent_requests_and_busy_workers():
    with TemporaryDirectory() as directory:
        coordinator = make_coordinator(Path(directory) / "node.sqlite", count=1)
        node = coordinator.raft_node
        try:
            results = await asyncio.wait_for(asyncio.gather(
                coordinator.request_task("worker_1"),
                coordinator.request_task("worker_1"),
                coordinator.request_task("worker_2"),
                coordinator.request_task("worker_1"),
                coordinator.request_task("worker_3"),
            ), timeout=3)
            assert [result.get("status") for result in results] == [
                "assigned", "already_assigned", "assigned", "already_assigned", None,
            ]
            assert [results[index]["task"]["task_id"] for index in (0, 1, 2, 3)] == [0, 0, 1, 0]
            assert all(results[index]["attempt"] == 1 for index in (0, 1, 2, 3))
            assert results[4] == {"task": None, "finished": False, "failed_count": 0}
            assert list(coordinator.queue.pending) == []
            assert [record["worker_id"] for record in coordinator.queue.tasks.values()] == ["worker_1", "worker_2"]
            assert len([entry for entry in node.logs if entry["msg"]["type"] == "ASSIGN_TASK"]) == 2

            results[0]["task"]["task_id"] = 99
            results[0]["job"]["width"] = 99
            assert coordinator.queue.tasks[0]["task"]["task_id"] == 0
            assert coordinator.job == make_job()
        finally:
            node.close()
    print("Concurrent requests assign different tasks; a busy worker keeps the same task and attempt!")


def test_replayed_assignment_preconditions():
    with TemporaryDirectory() as directory:
        first = {"type": "ASSIGN_TASK", "task_id": 0, "worker_id": "worker_1", "attempt": 1}
        commands = [
            {"type": "CREATE_JOB", "job": dict(make_job(), width=300)},
            first,
            first.copy(),
            dict(first, worker_id="worker_2"),
            dict(first, task_id=1),
            dict(first, task_id=1, worker_id="worker_2", attempt=2),
            dict(first, task_id=99, worker_id="worker_2"),
            dict(first, task_id=2, worker_id="worker_2"),
            dict(first, task_id=1, worker_id="worker_2"),
        ]
        node = make_leader(
            Path(directory) / "node.sqlite", [{"msg": command, "term": 3} for command in commands], count=1,
        )
        coordinator = RaftCoordinator(node)
        try:
            node.commit_log_entries()
            coordinator.apply_committed_entries()
            assert coordinator.applied_length == len(commands)
            assert list(coordinator.queue.pending) == [2]
            assert coordinator.queue.tasks[0]["worker_id"] == "worker_1"
            assert coordinator.queue.tasks[1]["worker_id"] == "worker_2"
            assert coordinator.queue.tasks[2]["status"] == "PENDING"
            assert [record["attempts"] for record in coordinator.queue.tasks.values()] == [1, 1, 0]
        finally:
            node.close()
    print("Replayed duplicates, conflicting owners, wrong attempts and out-of-order selections do not corrupt the queue!")


async def test_retry_after_uncertain_assignment():
    with TemporaryDirectory() as directory:
        coordinator = make_coordinator(Path(directory) / "node.sqlite")
        coordinator.commit_timeout = 0.1
        node = coordinator.raft_node
        try:
            async def acknowledge_sync_only():
                if node.logs[-1]["msg"]["type"] == "SYNC_QUEUE":
                    await acknowledge(node)

            with patch.object(node, "replicate_to_followers", side_effect=acknowledge_sync_only):
                try:
                    await coordinator.request_task("worker_1")
                except TimeoutError as error:
                    assert "may still commit" in str(error)
                else:
                    raise AssertionError("An uncommitted assignment must not be returned")
                assert node.logs[-1]["msg"]["type"] == "ASSIGN_TASK"
                assert node.commit_length == 2
                assert coordinator.queue.tasks[0]["status"] == "PENDING"
                assert not coordinator.request_lock.locked()

                retry = await coordinator.request_task("worker_1")
                assert retry["status"] == "already_assigned"
                assert retry["task"]["task_id"] == 0
                assert retry["attempt"] == 1
                assert list(coordinator.queue.pending) == [1]
                assert node.commit_length == 4
                assert len([entry for entry in node.logs if entry["msg"]["type"] == "ASSIGN_TASK"]) == 1
        finally:
            node.close()
    print("A timed-out assignment can commit later; retrying recovers it without assigning another task!")


async def test_new_leader_applies_older_entries_before_selecting():
    with TemporaryDirectory() as directory:
        logs = [
            {"msg": {"type": "CREATE_JOB", "job": make_job()}, "term": 2},
            {"msg": {"type": "ASSIGN_TASK", "task_id": 0, "worker_id": "worker_1", "attempt": 1}, "term": 2},
        ]
        node = make_leader(Path(directory) / "node.sqlite", logs, term=3)
        coordinator = RaftCoordinator(node)
        node.on_commit = coordinator.apply_committed_entries
        try:
            assert coordinator.job is None
            assert node.commit_length == 0

            async def replicate():
                await acknowledge(node)

            with patch.object(node, "replicate_to_followers", side_effect=replicate):
                result = await coordinator.request_task("worker_2")
            assert result["status"] == "assigned"
            assert result["task"]["task_id"] == 1
            assert result["attempt"] == 1
            assert coordinator.queue.tasks[0]["worker_id"] == "worker_1"
            assert node.logs[2] == {"msg": {"type": "SYNC_QUEUE"}, "term": 3}
            assert node.commit_length == coordinator.applied_length == 4
        finally:
            node.close()
    print("A new leader applies earlier jobs and assignments before selecting the next task!")


async def test_minority_and_leadership_changes():
    with TemporaryDirectory() as directory:
        coordinator = make_coordinator(Path(directory) / "node.sqlite")
        node = coordinator.raft_node
        try:
            async def replicate():
                await acknowledge(node)

            with patch.object(node, "replicate_to_followers", side_effect=replicate):
                await coordinator.request_task("worker_1")
                await coordinator.request_task("worker_2")
            expected_tasks = deepcopy(coordinator.queue.tasks)
            coordinator.commit_timeout = 0.05

            for worker_id in ("worker_1", "worker_3"):
                try:
                    await coordinator.request_task(worker_id)
                except TimeoutError:
                    pass
                else:
                    raise AssertionError("An isolated leader must not return an existing assignment or an empty queue")
                assert coordinator.queue.tasks == expected_tasks

            async def step_down_after_commit():
                await acknowledge(node)
                await node.receive_vote_response("node_2", node.current_term + 1, False)

            with patch.object(node, "replicate_to_followers", side_effect=step_down_after_commit):
                try:
                    await coordinator.request_task("worker_1")
                except RuntimeError as error:
                    assert "Leadership changed" in str(error)
                else:
                    raise AssertionError("A node that stepped down during synchronization must reject the request")

            before = len(node.logs)
            try:
                await coordinator.request_task("worker_1")
            except ValueError as error:
                assert "Only the leader" in str(error)
            else:
                raise AssertionError("A follower must not serve task requests")
            for worker_id in ("", "   ", None, 1):
                try:
                    await coordinator.request_task(worker_id)
                except ValueError:
                    pass
                else:
                    raise AssertionError("An invalid worker ID must be rejected")
            assert len(node.logs) == before
            assert coordinator.queue.tasks == expected_tasks
            assert not coordinator.request_lock.locked()
        finally:
            node.close()
    print("Minorities, followers, leadership changes and invalid worker IDs cannot return successful task assignments!")


if __name__ == "__main__":
    asyncio.run(test_assignment_waits_for_commit_and_recovers())
    asyncio.run(test_concurrent_requests_and_busy_workers())
    test_replayed_assignment_preconditions()
    asyncio.run(test_retry_after_uncertain_assignment())
    asyncio.run(test_new_leader_applies_older_entries_before_selecting())
    asyncio.run(test_minority_and_leadership_changes())
