import asyncio
import random
import time
from copy import deepcopy

from event_log import describe_entries
from events import EventRecorder
from protocols.Raft.message import (
    AppendEntriesMessage,
    AppendEntriesResultMessage,
    LogEntry,
    RequestVoteMessage,
    RequestVoteResultMessage,
)
from protocols.Raft.storage import RaftStorage
from protocols.Raft.transport import RaftTransport


class RaftNode:
    def __init__(self, node_id, database_path, nodes, election_timeout=(3, 5), transport=None):
        if node_id not in nodes:
            raise ValueError("The node ID must be included in nodes")
        if not 0 < election_timeout[0] <= election_timeout[1]:
            raise ValueError("Election timeout must be a positive range in seconds")
        self.node_id = node_id
        self.events = EventRecorder(node_id)
        self.nodes = dict(nodes)
        self.election_timeout = election_timeout
        self.heartbeat_interval = election_timeout[0] / 3
        self.broadcast_lock = asyncio.Lock()
        self.replication_tasks = {}
        self.on_commit = None
        self.event_loop_lag_ms = 0
        self.max_event_loop_lag_ms = 0
        if transport is None:
            self.transport = RaftTransport(self.nodes, events=self.events)
        else:
            self.transport = transport
        self.storage = RaftStorage(database_path)
        try:
            self.recover_crash()
        except Exception:
            self.storage.close()
            raise

    def recover_crash(self):
        self.current_term, self.voted_for, self.logs, self.commit_length = self.storage.load_state()
        self.delivered_messages = []
        for entry in self.logs[:self.commit_length]:
            self.delivered_messages.append(deepcopy(entry["msg"]))
        self.current_role = "Follower"
        self.current_leader = None
        self.votes_received = set()
        self.sent_length = {}
        self.acked_length = {}
        self.replication_deadline = 0
        self.last_replication_report = {}
        self.replication_acks = {}

        self.reset_election_timer()

    def reset_election_timer(self):
        minimum, maximum = self.election_timeout
        self.timeout = random.uniform(minimum, maximum)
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
        self.events.record("raft.election_started", f"Starting election in term {self.current_term}; voted for myself.",
                           term=self.current_term, role=self.current_role)
        await self.transport.broadcast(message)
        if self.current_term == next_term and self.current_role == "Candidate":
            self.reset_election_timer()
        return message

    async def receive_vote_request(self, candidate_id, candidate_term, candidate_log_length, candidate_log_term):
        if candidate_term > self.current_term:
            self.storage.save_state(candidate_term, None, self.logs, self.commit_length)
            self.current_term = candidate_term
            self.current_role = "Follower"
            self.current_leader = None
            self.voted_for = None
            self.votes_received = set()
            self.events.record("raft.stepped_down", f"Following a newer term: {candidate_term}.", term=candidate_term)

        last_term = 0
        if self.logs:
            last_term = self.logs[-1]["term"]
        log_ok = False
        if candidate_log_term > last_term:
            log_ok = True
        elif candidate_log_term == last_term:
            log_ok = candidate_log_length >= len(self.logs)

        vote_granted = (
            candidate_term == self.current_term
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
        self.events.record("raft.vote_decided", f"Vote for {candidate_id} in term {self.current_term}: {vote_granted}.",
                           term=self.current_term, candidate_id=candidate_id, vote_granted=vote_granted)
        await asyncio.to_thread(self.transport.send, candidate_id, message)
        return message

    async def receive_vote_response(self, voter_id, term, granted):
        if voter_id not in self.nodes:
            return

        if term > self.current_term:
            self.storage.save_state(term, None, self.logs, self.commit_length)
            self.current_term = term
            self.current_role = "Follower"
            self.current_leader = None
            self.voted_for = None
            self.votes_received = set()
            self.reset_election_timer()
            self.events.record("raft.stepped_down", f"Vote response revealed newer term {term}; becoming follower.", term=term)
            return

        if self.current_role != "Candidate":
            return
        if term != self.current_term or not granted:
            return

        self.votes_received.add(voter_id)
        self.events.record("raft.vote_counted", f"Counted vote from {voter_id} in term {term}.",
                           level="DEBUG", term=term, sender=voter_id, vote_count=len(self.votes_received))
        majority = len(self.nodes) // 2 + 1
        if len(self.votes_received) < majority:
            return

        self.current_role = "Leader"
        self.current_leader = self.node_id
        self.sent_length = {}
        self.acked_length = {self.node_id: len(self.logs)}
        self.replication_acks = {}
        for follower in self.nodes:
            if follower != self.node_id:
                self.sent_length[follower] = len(self.logs)
                self.acked_length[follower] = 0
        self.events.record("raft.leader_elected", f"Became leader in term {self.current_term} with {len(self.votes_received)} votes.",
                           term=self.current_term, voters=sorted(self.votes_received), role=self.current_role)
        self.replication_deadline = 0

    async def receive_log_request(self, leader_id, term, prefix_length, prefix_term, leader_commit, suffix):
        previous_commit = self.commit_length
        if term > self.current_term:
            self.storage.save_state(term, None, self.logs, self.commit_length)
            self.current_term = term
            self.voted_for = None

        if term == self.current_term:
            if self.current_role != "Follower" or self.current_leader != leader_id:
                self.events.record("raft.leader_followed", f"Following leader {leader_id} in term {term}.",
                                   leader_id=leader_id, term=term)
            self.current_role = "Follower"
            self.current_leader = leader_id
            self.votes_received = set()
            self.reset_election_timer()

        log_ok = False
        if prefix_length == 0:
            log_ok = True
        elif prefix_length <= len(self.logs):
            log_ok = self.logs[prefix_length - 1]["term"] == prefix_term
        success = term == self.current_term and log_ok
        ack = 0
        conflict_term = None
        conflict_index = None
        if success:
            self.append_entries(prefix_length, leader_commit, suffix)
            ack = prefix_length + len(suffix)
        elif term == self.current_term:
            if prefix_length > len(self.logs):
                conflict_index = len(self.logs)
            else:
                conflict_index = prefix_length - 1
                conflict_term = self.logs[conflict_index]["term"]
                while conflict_index > 0 and self.logs[conflict_index - 1]["term"] == conflict_term:
                    conflict_index -= 1

        message = AppendEntriesResultMessage(
            node_id=self.node_id,
            current_term=self.current_term,
            ack=ack,
            success=success,
            prefix_length=prefix_length,
            conflict_term=conflict_term,
            conflict_index=conflict_index,
        )
        received = describe_entries(suffix, prefix_length)
        committed = describe_entries(self.logs[previous_commit:self.commit_length], previous_commit)
        if success:
            self.events.record(
                "raft.ack_prepared", f"Acknowledging {ack} saved entries to {leader_id}; commit_length={self.commit_length}.",
                level="INFO" if received or committed else "DEBUG", receiver=leader_id, term=self.current_term,
                ack=ack, commit_length=self.commit_length,
            )
        elif not success:
            self.events.record(
                "raft.prefix_rejected", f"Rejected log request from {leader_id}: term or log prefix does not match.",
                sender=leader_id, term=self.current_term, received_term=term, prefix_length=prefix_length,
                log_length=len(self.logs), conflict_index=conflict_index, conflict_term=conflict_term,
            )
        await asyncio.to_thread(self.transport.send, leader_id, message)
        return message

    async def receive_log_response(self, follower_id, term, ack, success, prefix_length,
                                   conflict_term=None, conflict_index=None):
        if follower_id not in self.nodes or follower_id == self.node_id:
            return

        if term > self.current_term:
            self.storage.save_state(term, None, self.logs, self.commit_length)
            self.current_term = term
            self.current_role = "Follower"
            self.current_leader = None
            self.voted_for = None
            self.votes_received = set()
            self.reset_election_timer()
            self.events.record("raft.stepped_down", f"Log response revealed newer term {term}; becoming follower.", term=term)
            return

        if term != self.current_term or self.current_role != "Leader":
            return

        if success:
            if self.acked_length[follower_id] <= ack <= len(self.logs):
                self.replication_acks[follower_id] = (term, time.monotonic())
                previous_ack = self.acked_length[follower_id]
                self.sent_length[follower_id] = max(self.sent_length[follower_id], ack)
                self.acked_length[follower_id] = ack
                acknowledged = describe_entries(self.logs[previous_ack:ack], previous_ack)
                self.events.record("raft.ack_received", f"{follower_id} confirmed saving {ack} log entries.",
                                   level="INFO" if acknowledged else "DEBUG", sender=follower_id,
                                   term=term, ack=ack, previous_ack=previous_ack)
                self.commit_log_entries()
            return

        if prefix_length != self.sent_length[follower_id] or prefix_length <= self.acked_length[follower_id]:
            return

        next_prefix = prefix_length - 1
        if conflict_index is not None:
            next_prefix = conflict_index
            if conflict_term is not None:
                for index in range(len(self.logs) - 1, -1, -1):
                    if self.logs[index]["term"] == conflict_term:
                        next_prefix = index + 1
                        break

        if next_prefix >= prefix_length:
            next_prefix = prefix_length - 1
        if next_prefix < self.acked_length[follower_id]:
            next_prefix = self.acked_length[follower_id]
        self.sent_length[follower_id] = next_prefix
        self.events.record("raft.replication_retry", f"Retrying {follower_id} from log[{next_prefix}] instead of log[{prefix_length}].",
                           receiver=follower_id, term=term, prefix_length=next_prefix, previous_prefix=prefix_length)
        self.replication_deadline = 0

    def commit_log_entries(self):
        if self.current_role != "Leader":
            return

        majority = len(self.nodes) // 2 + 1
        commit_length = self.commit_length

        for index in range(self.commit_length, len(self.logs)):
            acks = 0
            for node_id in self.nodes:
                if self.acked_length.get(node_id, 0) > index:
                    acks += 1

            if acks < majority:
                break
            if self.logs[index]["term"] == self.current_term:
                commit_length = index + 1

        if commit_length == self.commit_length:
            return

        messages = []
        for entry in self.logs[self.commit_length:commit_length]:
            messages.append(deepcopy(entry["msg"]))
        self.storage.save_state(self.current_term, self.voted_for, self.logs, commit_length)
        committed = describe_entries(self.logs[self.commit_length:commit_length], self.commit_length)
        previous_commit = self.commit_length
        self.commit_length = commit_length
        self.delivered_messages.extend(messages)
        self.replication_deadline = 0
        voters = [node_id for node_id in self.nodes if self.acked_length.get(node_id, 0) >= commit_length]
        self.events.record("raft.entries_committed",
                           f"Majority {len(voters)}/{len(self.nodes)}; committed log[{previous_commit}] through log[{commit_length - 1}]; commit_length={commit_length}.",
                           level="INFO" if committed else "DEBUG", term=self.current_term, role=self.current_role,
                           log_start=previous_commit, log_end=commit_length, commit_length=commit_length, voters=voters)
        if self.on_commit is not None:
            self.on_commit()

    def append_entries(self, prefix_length, leader_commit, suffix):
        logs = self.logs.copy()
        received_length = prefix_length + len(suffix)

        if suffix and len(logs) > prefix_length:
            last_shared_index = min(len(logs), received_length) - 1
            suffix_index = last_shared_index - prefix_length
            if logs[last_shared_index]["term"] != suffix[suffix_index]["term"]:
                logs = logs[:prefix_length]

        if received_length > len(logs):
            first_missing_index = len(logs) - prefix_length
            logs.extend(deepcopy(suffix[first_missing_index:]))

        if logs[:self.commit_length] != self.logs[:self.commit_length]:
            raise ValueError("Cannot replace committed log entries")

        commit_length = min(leader_commit, received_length)
        if commit_length < self.commit_length:
            commit_length = self.commit_length

        messages = []
        for entry in logs[self.commit_length:commit_length]:
            messages.append(deepcopy(entry["msg"]))

        if logs != self.logs or commit_length != self.commit_length:
            self.storage.save_state(self.current_term, self.voted_for, logs, commit_length)

        received = describe_entries(suffix, prefix_length)
        if logs != self.logs:
            self.events.record("raft.log_saved", f"Saved {received or 'log update'} from {self.current_leader} to SQLite; log_length={len(logs)}.",
                               level="INFO" if received else "DEBUG", sender=self.current_leader, term=self.current_term,
                               log_start=prefix_length, log_end=received_length, log_length=len(logs))
        committed = describe_entries(logs[self.commit_length:commit_length], self.commit_length)
        previous_commit = self.commit_length
        self.logs = logs
        self.commit_length = commit_length
        self.delivered_messages.extend(messages)
        if previous_commit < commit_length:
            self.events.record("raft.entries_committed",
                               f"Leader {self.current_leader} confirmed commitment; commit_length={commit_length}.",
                               level="INFO" if committed else "DEBUG", term=self.current_term, role=self.current_role,
                               leader_id=self.current_leader, log_start=previous_commit, log_end=commit_length,
                               commit_length=commit_length)
        if messages and self.on_commit is not None:
            self.on_commit()

    async def broadcast_message(self, msg, forwarded=False):
        async with self.broadcast_lock:
            if self.current_role != "Leader":
                if forwarded:
                    raise ValueError("This node is no longer the leader")
                if self.current_leader is None or self.current_leader == self.node_id:
                    raise ValueError("Leader unknown; try again after a leader is discovered")
                return await asyncio.to_thread(
                    self.transport.forward_broadcast, self.current_leader, msg
                )

            entry = LogEntry(msg=msg, term=self.current_term).model_dump(mode="json")
            logs = self.logs + [entry]
            self.storage.save_state(self.current_term, self.voted_for, logs, self.commit_length)
            self.logs = logs
            self.acked_length[self.node_id] = len(self.logs)
            appended = describe_entries([entry], len(self.logs) - 1)
            self.events.record("raft.log_saved", f"Appended {appended or f'log[{len(logs) - 1}]'} to SQLite in term {self.current_term}.",
                               level="INFO" if appended else "DEBUG", term=self.current_term,
                               log_start=len(logs) - 1, log_end=len(logs), log_length=len(logs),
                               command_type=msg.get("type") if isinstance(msg, dict) else "message")
            self.commit_log_entries()
            result = {
                "leader_id": self.node_id,
                "term": self.current_term,
                "log_length": len(self.logs),
                "committed": False,
            }
            await self.replicate_to_followers()
            result["committed"] = (
                self.commit_length >= result["log_length"]
                and self.logs[result["log_length"] - 1] == entry
            )
            return result

    async def replicate_log(self, follower_id):
        if self.current_role != "Leader":
            return False
        prefix_length = self.sent_length[follower_id]
        prefix_term = 0
        if prefix_length > 0:
            prefix_term = self.logs[prefix_length - 1]["term"]
        message = AppendEntriesMessage(
            node_id=self.node_id,
            current_term=self.current_term,
            prefix_length=prefix_length,
            prefix_term=prefix_term,
            leader_commit=self.commit_length,
            suffix=self.logs[prefix_length:],
        )
        report = (self.current_term, prefix_length, len(self.logs), self.commit_length)
        previous = self.last_replication_report.get(follower_id)
        previous_commit = 0 if previous is None else previous[3]
        entries = describe_entries(self.logs[prefix_length:], prefix_length)
        committed = describe_entries(self.logs[previous_commit:self.commit_length], previous_commit)
        if report != previous and (entries or committed):
            detail = entries or "commit update"
            self.events.record("raft.replication_prepared", f"Preparing replication to {follower_id}: {detail}.",
                               receiver=follower_id, term=self.current_term, prefix_length=prefix_length,
                               entry_count=len(message.suffix), leader_commit=self.commit_length)
        self.last_replication_report[follower_id] = report
        sent = await asyncio.to_thread(self.transport.send, follower_id, message)
        if sent and self.current_role == "Leader":
            if (self.current_term != message.current_term
                    or len(self.logs) != prefix_length + len(message.suffix)
                    or self.commit_length != message.leader_commit
                    or self.sent_length.get(follower_id, 0) < prefix_length):
                self.replication_deadline = 0
        return sent

    async def replicate_to_followers(self):
        if self.current_role != "Leader":
            return
        self.replication_deadline = time.monotonic() + self.heartbeat_interval
        for follower in self.nodes:
            if follower == self.node_id:
                continue
            previous = self.replication_tasks.get(follower)
            if previous is not None and not previous.done():
                continue
            task = asyncio.create_task(self.replicate_log(follower))
            task.add_done_callback(self.replication_finished)
            self.replication_tasks[follower] = task

    def replication_finished(self, task):
        if not task.cancelled() and task.exception() is not None:
            self.events.record("raft.replication_error", f"Replication error: {task.exception()}", level="ERROR")

    async def finish_replication(self):
        await asyncio.gather(*self.replication_tasks.values(), return_exceptions=True)
        self.replication_tasks.clear()

    async def run(self):
        try:
            while True:
                if self.current_role == "Leader":
                    if time.monotonic() >= self.replication_deadline:
                        await self.replicate_to_followers()
                elif time.monotonic() >= self.election_deadline:
                    await self.suspect()
                wake_at = time.monotonic() + 0.05
                await asyncio.sleep(0.05)
                self.event_loop_lag_ms = max(0, (time.monotonic() - wake_at) * 1000)
                self.max_event_loop_lag_ms = max(self.max_event_loop_lag_ms, self.event_loop_lag_ms)
        finally:
            await self.finish_replication()

    def close(self):
        for task in self.replication_tasks.values():
            if not task.done():
                task.cancel()
        self.storage.close()
