import asyncio
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from coordinator.job import JobAlreadyExistsError, RenderJob
from protocols.Raft.node import RaftNode
from protocols.raft_coordinator import RaftCoordinator
from Tests.test_raft_commit import make_leader


def make_job():
    return RenderJob(width=200, height=100, tile_size=100).model_dump(mode="json")


async def wait_for_replication(node):
    async with asyncio.timeout(3):
        while len(node.transport.replications) < 2:
            await asyncio.sleep(0.01)


async def test_commit_before_queue_update_and_recovery():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        node = make_leader(path, [])
        coordinator = RaftCoordinator(node)
        job = make_job()
        submission = asyncio.create_task(coordinator.create_job(job))
        try:
            await wait_for_replication(node)
            assert node.commit_length == 0
            assert not submission.done()
            assert coordinator.job is None
            assert coordinator.queue.tasks == {}
            assert coordinator.applied_length == 0

            job["width"] = 300
            await node.receive_log_response("node_2", 3, 1, True, 0)
            result = await asyncio.wait_for(submission, timeout=3)

            assert result == {"leader_id": "node_1", "term": 3, "log_length": 1, "committed": True}
            assert coordinator.job == make_job()
            assert list(coordinator.queue.pending) == [0, 1]
            assert coordinator.queue.tasks[1]["task"]["col_start"] == 100
            assert coordinator.queue.tasks[1]["task"]["col_end"] == 200
            assert all(record["status"] == "PENDING" for record in coordinator.queue.tasks.values())
            assert coordinator.applied_length == 1
            coordinator.apply_committed_entries()
            assert list(coordinator.queue.pending) == [0, 1]
            assert node.storage.load_state()[3] == 1
        finally:
            submission.cancel()
            await asyncio.gather(submission, return_exceptions=True)
            node.close()

        recovered = RaftNode("node_1", path, node.nodes)
        try:
            replica = RaftCoordinator(recovered)
            replica.apply_committed_entries()
            assert recovered.current_role == "Follower"
            assert replica.job == make_job()
            assert replica.queue.tasks == coordinator.queue.tasks
            assert list(replica.queue.pending) == [0, 1]
            assert replica.applied_length == 1
        finally:
            recovered.close()
    print("The queue waits for commitment and can be rebuilt from the saved committed log!")


async def test_follower_and_storage_failure():
    with TemporaryDirectory() as directory:
        node = make_leader(Path(directory) / "node.sqlite", [], count=1)
        coordinator = RaftCoordinator(node)
        try:
            node.current_role = "Follower"
            node.current_leader = "node_2"
            try:
                await coordinator.create_job(make_job())
            except ValueError as error:
                assert "Only the leader" in str(error)
            else:
                raise AssertionError("A follower must not submit or forward a queue command")
            assert node.logs == []

            node.current_role = "Leader"
            node.current_leader = node.node_id
            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    await coordinator.create_job(make_job())
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("A failed save must not report success")
            assert node.logs == []
            assert coordinator.queue.tasks == {}
            assert coordinator.applied_length == 0

            result = await coordinator.create_job(make_job())
            assert result["committed"] is True
            assert list(coordinator.queue.pending) == [0, 1]
        finally:
            node.close()
    print("Follower requests and storage failures are rejected, and failures release the request lock!")


async def test_commit_timeout():
    with TemporaryDirectory() as directory:
        for stall in (False, True):
            node = make_leader(Path(directory) / f"node_{stall}.sqlite", [])
            coordinator = RaftCoordinator(node, commit_timeout=0.1)
            try:
                async def replicate():
                    if stall:
                        await asyncio.Event().wait()

                with patch.object(node, "replicate_to_followers", side_effect=replicate):
                    try:
                        await coordinator.create_job(make_job())
                    except TimeoutError as error:
                        assert "may still commit" in str(error)
                    else:
                        raise AssertionError("Sending alone must not count as commitment")

                assert node.commit_length == 0
                assert coordinator.job is None
                assert coordinator.queue.tasks == {}
                assert coordinator.applied_length == 0
                assert not coordinator.request_lock.locked()
                assert len(node.logs) == 1
            finally:
                node.close()
    print("Missing acknowledgements and a stalled send time out without changing the queue!")


async def test_leadership_change_and_replaced_entry():
    with TemporaryDirectory() as directory:
        for replace in (False, True):
            node = make_leader(Path(directory) / f"node_{replace}.sqlite", [])
            coordinator = RaftCoordinator(node)
            submission = asyncio.create_task(coordinator.create_job(make_job()))
            try:
                await wait_for_replication(node)
                if replace:
                    replacement = {"msg": node.logs[0]["msg"], "term": 4}
                    node.storage.save_state(4, None, [replacement], 1)
                    node.recover_crash()
                else:
                    await node.receive_vote_response("node_2", 4, False)

                try:
                    await asyncio.wait_for(submission, timeout=3)
                except RuntimeError as error:
                    assert ("replaced" if replace else "Leadership changed") in str(error)
                else:
                    raise AssertionError("A changed leader or replaced entry must not produce false success")

                assert coordinator.job is None
                assert coordinator.queue.tasks == {}
                assert coordinator.applied_length == 0
            finally:
                submission.cancel()
                await asyncio.gather(submission, return_exceptions=True)
                node.close()
    print("Leadership changes and replacement entries cannot falsely acknowledge the original command!")


async def test_job_retries_and_conflicts():
    with TemporaryDirectory() as directory:
        node = make_leader(Path(directory) / "node.sqlite", [], count=1)
        coordinator = RaftCoordinator(node)
        try:
            first_job = make_job()
            other_job = dict(first_job, width=300)
            results = await asyncio.gather(
                coordinator.create_job(first_job),
                coordinator.create_job(other_job),
                return_exceptions=True,
            )
            assert results[0]["committed"] is True
            assert isinstance(results[1], JobAlreadyExistsError)
            assert coordinator.job == first_job
            assert list(coordinator.queue.pending) == [0, 1]

            retry = await coordinator.create_job(first_job)
            assert retry["committed"] is True
            assert len(node.logs) == node.commit_length == coordinator.applied_length == 3
            assert list(coordinator.queue.pending) == [0, 1]
            assert coordinator.get_status()["tasks"]["PENDING"] == {"count": 2, "tasks": [0, 1]}

            snapshot = coordinator.get_status()
            snapshot["job"]["width"] = 999
            snapshot["tasks"]["PENDING"]["tasks"].clear()
            assert coordinator.job == first_job
            assert list(coordinator.queue.pending) == [0, 1]

            for invalid_job in (dict(first_job, tile_size=0), dict(first_job, real_max=-3)):
                try:
                    await coordinator.create_job(invalid_job)
                except ValueError:
                    pass
                else:
                    raise AssertionError("Invalid jobs must be rejected before entering the log")
            assert len(node.logs) == 3
        finally:
            node.close()
    print("Repeated submissions do not duplicate tiles, and conflicting or invalid jobs are handled safely!")


if __name__ == "__main__":
    asyncio.run(test_commit_before_queue_update_and_recovery())
    asyncio.run(test_follower_and_storage_failure())
    asyncio.run(test_commit_timeout())
    asyncio.run(test_leadership_change_and_replaced_entry())
    asyncio.run(test_job_retries_and_conflicts())
