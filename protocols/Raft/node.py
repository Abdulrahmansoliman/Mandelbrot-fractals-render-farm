import asyncio
import random
import time

from protocols.Raft.message import RequestVoteMessage, RequestVoteResultMessage
from protocols.Raft.storage import RaftStorage
from protocols.Raft.transport import RaftTransport


class RaftNode:
    def __init__(self, node_id, database_path, nodes, election_timeout=(3, 5), transport=None):
        if node_id not in nodes:
            raise ValueError("The node ID must be included in nodes")
        if not 0 < election_timeout[0] <= election_timeout[1]:
            raise ValueError("Election timeout must be a positive range in seconds")
        self.node_id = node_id
        self.nodes = dict(nodes)
        self.election_timeout = election_timeout
        self.transport = transport if transport is not None else RaftTransport(self.nodes)
        self.storage = RaftStorage(database_path)
        try:
            self.recover_crash()
        except Exception:
            self.storage.close()
            raise

    def recover_crash(self):
        self.current_term, self.voted_for, self.logs, self.commit_length = self.storage.load_state()
        self.current_role = "Follower"
        self.current_leader = None
        self.votes_received = set()
        self.sent_length = {}
        self.acked_length = {}

        self.reset_election_timer()

    def reset_election_timer(self):
        self.timeout = random.uniform(*self.election_timeout)
        self.election_deadline = time.monotonic() + self.timeout

    async def suspect(self):
        next_term = self.current_term + 1
        self.storage.save_state(next_term, self.node_id, self.logs, self.commit_length)
        self.current_term = next_term
        self.current_role = "Candidate"
        self.current_leader = None
        self.voted_for = self.node_id
        self.votes_received = {self.node_id}

        last_term = 0

        if self.logs:
            last_term = self.logs[-1]["term"]

        message = RequestVoteMessage(
            node_id=self.node_id,
            current_term=self.current_term,
            log_length=len(self.logs),
            last_term=last_term,
        )
        print(f"{self.node_id}: Candidate in term {self.current_term}", flush=True)
        await self.transport.broadcast(message)
        if self.current_term == next_term and self.current_role == "Candidate":
            self.reset_election_timer()
        return message

    async def receive_vote_request(self, candidate_id, c_term, c_log_length, c_log_term):
        if c_term > self.current_term:
            self.storage.save_state(c_term, None, self.logs, self.commit_length)
            self.current_term = c_term
            self.current_role = "Follower"
            self.current_leader = None
            self.voted_for = None
            self.votes_received = set()

        last_term = 0
        if self.logs:
            last_term = self.logs[-1]["term"]
        log_ok = (c_log_term > last_term) or (
            c_log_term == last_term and c_log_length >= len(self.logs)
        )
        vote_granted = (
            c_term == self.current_term
            and log_ok
            and self.voted_for in (None, candidate_id)
        )

        if vote_granted:
            self.storage.save_state(self.current_term, candidate_id, self.logs, self.commit_length)
            self.voted_for = candidate_id
            self.reset_election_timer()

        message = RequestVoteResultMessage(
            node_id=self.node_id,
            current_term=self.current_term,
            vote_granted=vote_granted,
        )
        print(f"{self.node_id}: vote for {candidate_id} in term {self.current_term}: {vote_granted}", flush=True)
        await asyncio.to_thread(self.transport.send, candidate_id, message)
        return message

    async def run(self):
        while True:
            if self.current_role != "Leader" and time.monotonic() >= self.election_deadline:
                await self.suspect()
            await asyncio.sleep(0.05)

    def close(self):
        self.storage.close()
