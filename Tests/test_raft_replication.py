import asyncio
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import patch

from protocols.Raft.message import AppendEntriesMessage
from protocols.Raft.transport import RaftTransport
from protocols.raft_coordinator import RaftCoordinator
from Tests.test_raft_commit import make_leader


async def test_slow_follower_does_not_block_commit():
    with TemporaryDirectory() as directory:
        node = make_leader(Path(directory) / "node.sqlite", [])
        coordinator = RaftCoordinator(node, commit_timeout=2)
        node.on_commit = coordinator.apply_committed_entries
        release = Event()
        slow_started = asyncio.Event()
        loop = asyncio.get_running_loop()
        slow_calls = []

        def send(follower, message):
            if follower == "node_3":
                slow_calls.append(message)
                loop.call_soon_threadsafe(slow_started.set)
                assert release.wait(5), "Test did not release the slow follower"
                return False
            reply = node.receive_log_response(
                follower, message.current_term,
                message.prefix_length + len(message.suffix), True, message.prefix_length,
            )
            asyncio.run_coroutine_threadsafe(reply, loop).result(timeout=3)
            return True

        node.transport.send = send
        runner = asyncio.create_task(node.run())
        try:
            result = await asyncio.wait_for(coordinator.create_job({
                "width": 2, "height": 2, "tile_size": 2, "max_iterations": 10,
            }), timeout=2)
            await asyncio.wait_for(slow_started.wait(), timeout=1)
            assert result["committed"] is True
            assert coordinator.applied_length == node.commit_length == 1
            assert not release.is_set()

            assignment = await asyncio.wait_for(coordinator.request_task("worker_1"), timeout=2)
            assert assignment["task"]["task_id"] == 0
            assert coordinator.queue.tasks[0]["status"] == "RUNNING"
            assert coordinator.applied_length == node.commit_length == 3
            assert len(slow_calls) == 1
            assert not node.replication_tasks["node_3"].done()

            runner.cancel()
            await asyncio.sleep(0)
            assert not runner.done(), "Shutdown must drain the outstanding send"
        finally:
            release.set()
            if not runner.cancelling():
                runner.cancel()
            with suppress(asyncio.CancelledError):
                await runner
            node.close()
        assert node.replication_tasks == {}
    print("A majority commits and applies multiple commands while one follower is blocked; sends stay bounded and drain on shutdown!")


def test_transport_log_summary():
    transport = RaftTransport({"node_2": "http://unused"})
    message = AppendEntriesMessage(
        node_id="node_1", current_term=2, prefix_length=0,
        prefix_term=0, leader_commit=0, suffix=[],
    )
    with patch.object(transport.events, "record") as log, patch(
        "protocols.Raft.transport.time.monotonic", side_effect=[0, 1, 2, 6],
    ):
        for _ in range(4):
            transport.report_send("node_2", message, "connection failed")
        assert log.call_count == 2
        assert "4 failed sends" in log.call_args.args[1]
        transport.report_send("node_2", message)
        assert "replies resumed after 4 failed sends" in log.call_args.args[1]
        transport.report_send("node_2", message)
        assert log.call_count == 3
        assert transport.failures == {}
    print("Repeated transport failures are summarized, successful recovery is shown, and healthy heartbeats stay quiet!")


if __name__ == "__main__":
    asyncio.run(test_slow_follower_does_not_block_commit())
    test_transport_log_summary()
