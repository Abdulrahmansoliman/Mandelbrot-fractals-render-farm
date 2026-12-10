import asyncio
import time
from copy import deepcopy
from threading import Lock

import requests

from events import EventRecorder
from demo_timing import DemoTiming
from events.context import message_fields, new_message_headers, trace_from_headers
from network.client import FaultyHttpClient, NetworkFault


class RaftTransport:
    def __init__(self, nodes, request_timeout=1, events=None, speed_factor=1):
        self.nodes = dict(nodes)
        self.timing = DemoTiming(speed_factor)
        self.request_timeout = self.timing.scale(request_timeout)
        self.failures = {}
        self.successful_links = set()
        self.log_lock = Lock()
        self.events = events or EventRecorder("transport")
        self.network = FaultyHttpClient(events=self.events)

    def report_send(self, node_id, message, reason=None):
        key = (node_id, message.message_type.value)
        actor = f"{message.node_id} -> {node_id}"
        label = f"{message.message_type.value} (term {message.current_term})"
        with self.log_lock:
            if reason is None:
                failures = self.failures.pop(key, None)
                if failures is not None:
                    self.events.record("network.link_recovered", f"{actor}: {label} HTTP replies resumed after {failures['count']} failed sends.",
                                       receiver=node_id, failed_sends=failures["count"], **message_fields(message))
                elif key not in self.successful_links:
                    detail = "later successes stay in event files" if self.events.directory is not None else "later successes stay quiet"
                    self.events.record("network.link_available", f"{actor}: {label} HTTP request succeeded; {detail}.",
                                       receiver=node_id, **message_fields(message))
                self.successful_links.add(key)
                return

            now = time.monotonic()
            failures = self.failures.get(key)
            if failures is None:
                self.failures[key] = {"count": 1, "last_report": now}
                self.events.record("network.link_failure", f"{actor}: {label} failed: {reason}; repeats summarized every 5s.",
                                   level="WARNING", receiver=node_id, reason=reason, **message_fields(message))
            else:
                failures["count"] += 1
                if now - failures["last_report"] >= 5:
                    failures["last_report"] = now
                    self.events.record("network.link_failure", f"{actor}: {failures['count']} failed sends so far; {reason}.",
                                       level="WARNING", receiver=node_id, reason=reason,
                                       failed_sends=failures["count"], **message_fields(message))

    def send(self, node_id, message):
        url = self.nodes[node_id].rstrip("/")
        headers = new_message_headers()
        fields = trace_from_headers(headers) | message_fields(message)
        fields.update(sender=message.node_id, receiver=node_id)
        started = time.monotonic()
        self.events.record("network.send_started", f"Sending {fields['message_type']} to {node_id}.", level="DEBUG", **fields)
        payload = message.model_dump(mode="json")
        self.timing.delay_message(self.events, **fields)
        try:
            with requests.Session() as client:
                client.trust_env = False
                response = self.network.post(
                    client,
                    f"{url}/raft/messages",
                    sender=message.node_id, receiver=node_id, fields=fields,
                    json=payload,
                    headers=headers,
                    timeout=self.request_timeout,
                )
                response.raise_for_status()
            self.events.record("network.http_succeeded", f"{node_id} returned HTTP {response.status_code} for {fields['message_type']}.",
                               level="DEBUG", http_status=response.status_code,
                               duration_ms=round((time.monotonic() - started) * 1000, 3), **fields)
            self.report_send(node_id, message)
            return True
        except requests.RequestException as error:
            if isinstance(error, NetworkFault):
                reason = str(error)
            elif isinstance(error, requests.Timeout):
                reason = f"HTTP timeout ({self.request_timeout}s); delivery is uncertain"
            elif isinstance(error, requests.ConnectionError):
                reason = "connection failed"
            else:
                reason = str(error)
            self.events.record("network.send_failed", f"No successful HTTP reply from {node_id}: {reason}.",
                               level="DEBUG", reason=reason, delivery=getattr(error, "delivery", "uncertain"),
                               duration_ms=round((time.monotonic() - started) * 1000, 3), **fields)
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
        headers = new_message_headers()
        fields = trace_from_headers(headers)
        self.events.record("network.send_started", f"Forwarding broadcast to {leader_id}.", level="DEBUG",
                           sender=self.events.node_id, receiver=leader_id, message_type="Broadcast", **fields)
        payload = {"msg": deepcopy(msg)}
        self.timing.delay_message(self.events, sender=self.events.node_id, receiver=leader_id,
                                  message_type="Broadcast", **fields)
        try:
            with requests.Session() as client:
                client.trust_env = False
                response = self.network.post(
                    client,
                    f"{url}/raft/broadcast",
                    sender=self.events.node_id, receiver=leader_id, fields=fields,
                    params={"forwarded": "true"},
                    json=payload,
                    headers=headers,
                    timeout=self.request_timeout,
                )
                response.raise_for_status()
                self.events.record("network.http_succeeded", f"{leader_id} accepted the forwarded broadcast; commitment is separate.",
                                   level="DEBUG", receiver=leader_id, http_status=response.status_code, **fields)
                return response.json()
        except requests.RequestException as error:
            self.events.record("network.send_failed", f"Forwarding to {leader_id} failed; delivery is uncertain.",
                               level="WARNING", receiver=leader_id, delivery="uncertain", **fields)
            raise ConnectionError("Forwarding failed; the request may already be in the leader's log") from error
