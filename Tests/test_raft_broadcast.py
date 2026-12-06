import asyncio
import sqlite3
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from protocols.Raft.node import RaftNode
from Tests.test_raft_node import RecordingTransport


async def test_broadcast():
    nodes = {f"node_{number}": f"http://127.0.0.1:{8010 + number}" for number in range(1, 4)}
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        transport = RecordingTransport(path)
        node = RaftNode("node_1", path, nodes, transport=transport)
        try:
            await node.suspect()
            await node.receive_vote_response("node_2", 1, True)
            await node.replicate_to_followers()
            await node.finish_replication()
            assert len(transport.replications) == 2
            assert all(message.suffix == [] for _, message in transport.replications)

            result = await node.broadcast_message({"operation": "add_task", "task_id": 0})
            await node.finish_replication()
            assert result == {"leader_id": "node_1", "term": 1, "log_length": 1, "committed": False}
            assert node.acked_length == {"node_1": 1, "node_2": 0, "node_3": 0}
            assert node.commit_length == 0
            assert {follower for follower, _ in transport.replications} == {"node_2", "node_3"}
            assert node.storage.load_state()[2] == node.logs
            for _, message in transport.replications[-2:]:
                assert message.prefix_length == message.prefix_term == 0
                assert message.leader_commit == 0
                assert message.model_dump(mode="json")["suffix"] == node.logs

            await asyncio.gather(node.broadcast_message("second"), node.broadcast_message("third"))
            await node.finish_replication()
            assert [entry["msg"] for entry in node.logs][1:] == ["second", "third"]

            sent = len(transport.replications)
            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    await node.broadcast_message("must not append")
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("A failed save must stop the append and send")
            assert len(node.logs) == node.acked_length["node_1"] == 3
            assert len(transport.replications) == sent

            node.sent_length["node_2"] = 1
            await node.replicate_log("node_2")
            message = transport.replications[-1][1]
            assert message.prefix_length == message.prefix_term == 1
            assert message.model_dump(mode="json")["suffix"] == node.logs[1:]

            node.heartbeat_interval = 0.02
            node.replication_deadline = 0
            task = asyncio.create_task(node.run())
            try:
                async def wait_for_sends():
                    while len(transport.replications) < sent + 5:
                        await asyncio.sleep(0.01)
                await asyncio.wait_for(wait_for_sends(), timeout=3)
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        finally:
            node.close()

        recovered = RaftNode("node_1", path, nodes, transport=transport)
        try:
            assert len(recovered.logs) == 3
            assert recovered.commit_length == 0
            assert recovered.current_role == "Follower"
            try:
                await recovered.broadcast_message("unknown leader")
            except ValueError:
                pass
            else:
                raise AssertionError("An unknown leader must not accept a message")

            recovered.current_leader = "node_2"
            loop = asyncio.get_running_loop()
            started = asyncio.Event()
            release = asyncio.Event()
            calls = []

            def forward(leader, msg):
                calls.append((leader, msg))
                if msg == "first":
                    loop.call_soon_threadsafe(started.set)
                    asyncio.run_coroutine_threadsafe(release.wait(), loop).result(timeout=3)
                return {"msg": msg}

            recovered.transport.forward_broadcast = forward
            first = asyncio.create_task(recovered.broadcast_message("first"))
            await asyncio.wait_for(started.wait(), timeout=3)
            second = asyncio.create_task(recovered.broadcast_message("second"))
            try:
                await asyncio.sleep(0.05)
                assert calls == [("node_2", "first")]
            finally:
                release.set()
                await asyncio.gather(first, second)
            assert calls == [("node_2", "first"), ("node_2", "second")]
            assert len(recovered.logs) == 3

            try:
                await recovered.broadcast_message("no forwarding loop", forwarded=True)
            except ValueError:
                pass
            else:
                raise AssertionError("A forwarded request must not be forwarded again")
        finally:
            recovered.close()

    print("Raft durable append, outgoing replication, periodic sends and ordered forwarding tests passed!")


if __name__ == "__main__":
    asyncio.run(test_broadcast())
