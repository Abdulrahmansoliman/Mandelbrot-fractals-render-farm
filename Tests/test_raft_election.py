import asyncio
import sqlite3
import time
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from protocols.Raft.node import RaftNode
from Tests.test_raft_node import RecordingTransport


async def test_election():
    nodes = {f"node_{number}": f"http://127.0.0.1:{8010 + number}" for number in range(1, 5)}
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        node = RaftNode("node_1", path, nodes, transport=RecordingTransport(path))
        try:
            await node.receive_vote_response("node_2", 0, True)
            assert node.current_role == "Follower"
            assert node.votes_received == set()

            node.logs = [{"msg": "a", "term": 1}]
            await node.suspect()
            await node.receive_vote_response("node_2", 0, True)
            await node.receive_vote_response("node_2", 1, False)
            await node.receive_vote_response("unknown", 1, True)
            await node.receive_vote_response("node_1", 1, True)
            assert node.votes_received == {"node_1"}

            await node.receive_vote_response("node_2", 1, True)
            await node.receive_vote_response("node_2", 1, True)
            assert node.votes_received == {"node_1", "node_2"}
            assert node.current_role == "Candidate"

            node.replication_deadline = float("inf")
            with patch.object(node, "replicate_to_followers", side_effect=AssertionError("The vote handler must finish without waiting for replication")):
                await node.receive_vote_response("node_3", 1, True)
            assert node.current_role == "Leader"
            assert node.current_leader == "node_1"
            assert node.replication_deadline == 0
            assert node.sent_length == {"node_2": 1, "node_3": 1, "node_4": 1}
            assert node.acked_length == {"node_1": 1, "node_2": 0, "node_3": 0, "node_4": 0}

            node.sent_length["node_2"] = 0
            await node.receive_vote_response("node_3", 1, True)
            assert node.sent_length["node_2"] == 0
            node.election_deadline = 0
            task = asyncio.create_task(node.run())
            try:
                async def wait_for_replication():
                    while len(node.transport.replications) < 3:
                        await asyncio.sleep(0.01)
                await asyncio.wait_for(wait_for_replication(), timeout=3)
                assert node.current_role == "Leader"
                assert node.current_term == 1
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

            with patch.object(node.storage, "save_state", side_effect=sqlite3.OperationalError("disk failed")):
                try:
                    await node.receive_vote_response("node_2", 2, False)
                except sqlite3.OperationalError:
                    pass
                else:
                    raise AssertionError("Storage failure must stop the term change")
            assert node.current_term == 1
            assert node.current_role == "Leader"

            await node.receive_vote_response("node_2", 2, False)
            assert node.current_term == 2
            assert node.current_role == "Follower"
            assert node.current_leader is None
            assert node.voted_for is None
            assert node.votes_received == set()
            assert node.election_deadline > time.monotonic()
            assert node.storage.load_state()[:2] == (2, None)
            await node.receive_vote_response("node_4", 1, True)
            assert node.current_role == "Follower"
            assert node.votes_received == set()
        finally:
            node.close()

        recovered = RaftNode("node_1", path, nodes)
        try:
            assert recovered.current_term == 2
            assert recovered.voted_for is None
            assert recovered.current_role == "Follower"
        finally:
            recovered.close()

    print("Raft majority, duplicate/stale votes, leader timer and persisted step-down tests passed!")


if __name__ == "__main__":
    asyncio.run(test_election())
