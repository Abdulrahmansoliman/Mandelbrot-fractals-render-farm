import asyncio

import requests


class RaftTransport:
    def __init__(self, nodes, request_timeout=1):
        self.nodes = dict(nodes)
        self.request_timeout = request_timeout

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
            return True
        except requests.RequestException as error:
            if isinstance(error, requests.Timeout):
                reason = f"HTTP timeout ({self.request_timeout}s); delivery is uncertain"
            elif isinstance(error, requests.ConnectionError):
                reason = "connection failed"
            else:
                reason = str(error)
            print(
                f"{message.node_id} -> {node_id}: {message.message_type.value} "
                f"(term {message.current_term}) failed: {reason}",
                flush=True,
            )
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
