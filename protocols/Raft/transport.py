import asyncio
import time
from threading import Lock

import requests

from event_log import log_event


class RaftTransport:
    def __init__(self, nodes, request_timeout=1):
        self.nodes = dict(nodes)
        self.request_timeout = request_timeout
        self.failures = {}
        self.successful_links = set()
        self.log_lock = Lock()

    def report_send(self, node_id, message, reason=None):
        key = (node_id, message.message_type.value)
        actor = f"{message.node_id} -> {node_id}"
        label = f"{message.message_type.value} (term {message.current_term})"
        with self.log_lock:
            if reason is None:
                failures = self.failures.pop(key, None)
                if failures is not None:
                    log_event(actor, f"{label}: HTTP delivery recovered after {failures['count']} failed sends")
                elif key not in self.successful_links:
                    log_event(actor, f"{label}: HTTP delivery succeeded; repeated successes stay quiet")
                self.successful_links.add(key)
                return

            now = time.monotonic()
            failures = self.failures.get(key)
            if failures is None:
                self.failures[key] = {"count": 1, "last_report": now}
                log_event(actor, f"{label} failed: {reason}; repeats summarized every 5s")
            else:
                failures["count"] += 1
                if now - failures["last_report"] >= 5:
                    failures["last_report"] = now
                    log_event(actor, f"{label}: still failing, {failures['count']} failed sends so far; {reason}")

    def send(self, node_id, message):
        url = self.nodes[node_id].rstrip("/")
        try:
            with requests.Session() as client:
                client.trust_env = False
                response = client.post(
                    f"{url}/raft/messages",
                    json=message.model_dump(mode="json"),
                    timeout=self.request_timeout,
                )
                response.raise_for_status()
            self.report_send(node_id, message)
            return True
        except requests.RequestException as error:
            if isinstance(error, requests.Timeout):
                reason = f"HTTP timeout ({self.request_timeout}s); delivery is uncertain"
            elif isinstance(error, requests.ConnectionError):
                reason = "connection failed"
            else:
                reason = str(error)
            self.report_send(node_id, message, reason)
            return False

    async def broadcast(self, message):
        node_ids = list(self.nodes)
        pending_sends = []
        for node_id in node_ids:
            pending_sends.append(asyncio.to_thread(self.send, node_id, message))

        results = await asyncio.gather(*pending_sends)
        results_by_node = {}
        for index, node_id in enumerate(node_ids):
            results_by_node[node_id] = results[index]
        return results_by_node

    def forward_broadcast(self, leader_id, msg):
        url = self.nodes[leader_id].rstrip("/")
        try:
            with requests.Session() as client:
                client.trust_env = False
                response = client.post(
                    f"{url}/raft/broadcast",
                    params={"forwarded": "true"},
                    json={"msg": msg},
                    timeout=self.request_timeout,
                )
                response.raise_for_status()
                return response.json()
        except requests.RequestException as error:
            raise ConnectionError("Forwarding failed; the request may already be in the leader's log") from error
